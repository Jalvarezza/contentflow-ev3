// Compatible con MongoDB Atlas M0 ($out como string sobre contentflow_analitica)

const srcDb = db.getSiblingDB("contentflow");
const destDb = db.getSiblingDB("contentflow_analitica");

print("=== INICIANDO PROCESAMIENTO ETL EN MONGODB ATLAS ===");

// Detectar campo de autor en publicaciones
const samplePub = srcDb.publicaciones.findOne();
const pubAuthorField = samplePub && samplePub.autor_id !== undefined
  ? "autor_id"
  : (samplePub && samplePub.creador_id !== undefined ? "creador_id" : "usuario_id");

// Preparar colecciones espejo temporales en contentflow_analitica para que $out (string) funcione en M0
print("0/3 Sincronizando datos base hacia contentflow_analitica...");
destDb.publicaciones.drop();
destDb.usuarios.drop();
destDb.campanas.drop();
destDb.reacciones_limpias.drop();
destDb.comentarios.drop();

destDb.publicaciones.insertMany(srcDb.publicaciones.find().toArray());
destDb.usuarios.insertMany(srcDb.usuarios.find().toArray());
destDb.campanas.insertMany(srcDb.campanas.find().toArray());
destDb.reacciones_limpias.insertMany(srcDb.reacciones_limpias.find().toArray());
destDb.comentarios.insertMany(srcDb.comentarios.find().toArray());

destDb.reacciones_limpias.createIndex({ publicacion_id: 1 });
destDb.reacciones_limpias.createIndex({ usuario_id: 1 });
destDb.comentarios.createIndex({ publicacion_id: 1 });
destDb.comentarios.createIndex({ usuario_id: 1 });
destDb.publicaciones.createIndex({ [pubAuthorField]: 1 });

// -----------------------------------------------------------------------------
// 1. COLECCIÓN: interacciones_publicacion (600 documentos)
// T2, T4 ($toDate), T5 ($lookup), T6 (interacciones)
// -----------------------------------------------------------------------------
print("1/3 Construyendo interacciones_publicacion...");

destDb.publicaciones.aggregate([
  {
    $addFields: {
      fecha_dt: { $toDate: "$fecha_publicacion" } // T4
    }
  },
  {
    $lookup: {
      from: "reacciones_limpias",
      localField: "_id",
      foreignField: "publicacion_id",
      as: "reacs"
    }
  },
  {
    $lookup: {
      from: "comentarios",
      localField: "_id",
      foreignField: "publicacion_id",
      as: "coms_raw"
    }
  },
  {
    $project: {
      _id: 1,
      categoria: 1,
      tipo: 1,
      fecha_publicacion: "$fecha_dt",
      hora: { $hour: "$fecha_dt" },
      reacciones: { $size: "$reacs" },
      // T2: Excluir comentarios vacíos (campo "comentario")
      comentarios: {
        $size: {
          $filter: {
            input: "$coms_raw",
            as: "c",
            cond: {
              $gt: [
                { $strLenCP: { $trim: { input: { $ifNull: ["$$c.comentario", ""] } } } },
                0
              ]
            }
          }
        }
      }
    }
  },
  {
    $addFields: {
      interacciones: { $add: ["$reacciones", "$comentarios"] } // T6
    }
  },
  {
    $out: "interacciones_publicacion"
  }
]);

// -----------------------------------------------------------------------------
// 2. COLECCIÓN: actividad_usuario (300 documentos)
// T2, T3 (normalizar país -> 6), T5 ($lookup), T6 (interacciones y segmento)
// -----------------------------------------------------------------------------
print("2/3 Construyendo actividad_usuario...");

destDb.usuarios.aggregate([
  {
    // T3: Eliminar espacios y capitalizar primera letra
    $addFields: {
      pais_trim: { $trim: { input: "$pais" } }
    }
  },
  {
    $addFields: {
      pais_norm: {
        $concat: [
          { $toUpper: { $substrCP: ["$pais_trim", 0, 1] } },
          {
            $toLower: {
              $substrCP: [
                "$pais_trim",
                1,
                { $max: [0, { $subtract: [{ $strLenCP: "$pais_trim" }, 1] }] }
              ]
            }
          }
        ]
      }
    }
  },
  {
    $lookup: {
      from: "publicaciones",
      localField: "_id",
      foreignField: pubAuthorField,
      as: "pubs"
    }
  },
  {
    $lookup: {
      from: "reacciones_limpias",
      localField: "_id",
      foreignField: "usuario_id",
      as: "reacs"
    }
  },
  {
    $lookup: {
      from: "comentarios",
      localField: "_id",
      foreignField: "usuario_id",
      as: "coms_raw"
    }
  },
  {
    $addFields: {
      coms_validos: {
        $filter: {
          input: "$coms_raw",
          as: "c",
          cond: {
            $gt: [
              { $strLenCP: { $trim: { input: { $ifNull: ["$$c.comentario", ""] } } } },
              0
            ]
          }
        }
      }
    }
  },
  {
    $addFields: {
      interacciones: {
        $add: [
          { $size: "$pubs" },
          { $size: "$reacs" },
          { $size: "$coms_validos" }
        ]
      }
    }
  },
  {
    $project: {
      _id: 1,
      nombre: 1,
      pais: "$pais_norm",
      dispositivo: 1,
      interacciones: 1,
      segmento: {
        $switch: {
          branches: [
            { case: { $gte: ["$interacciones", 40] }, then: "Alto" },
            { case: { $gte: ["$interacciones", 10] }, then: "Medio" },
            { case: { $gte: ["$interacciones", 1] },  then: "Bajo" }
          ],
          default: "Inactivo"
        }
      }
    }
  },
  {
    $out: "actividad_usuario"
  }
]);

// -----------------------------------------------------------------------------
// 3. COLECCIÓN: cumplimiento_campanas (12 documentos)
// T2, T5 (cruce via publicaciones_asociadas), T6 (% cumplimiento 1 decimal y estado)
// -----------------------------------------------------------------------------
print("3/3 Construyendo cumplimiento_campanas...");

destDb.campanas.aggregate([
  {
    $lookup: {
      from: "reacciones_limpias",
      localField: "publicaciones_asociadas",
      foreignField: "publicacion_id",
      as: "reacs"
    }
  },
  {
    $lookup: {
      from: "comentarios",
      localField: "publicaciones_asociadas",
      foreignField: "publicacion_id",
      as: "coms_raw"
    }
  },
  {
    $addFields: {
      reacciones_logradas: { $size: "$reacs" },
      // T2: Solo comentarios con texto en campo "comentario"
      comentarios_logrados: {
        $size: {
          $filter: {
            input: "$coms_raw",
            as: "c",
            cond: {
              $gt: [
                { $strLenCP: { $trim: { input: { $ifNull: ["$$c.comentario", ""] } } } },
                0
              ]
            }
          }
        }
      },
      meta_reacciones: "$metricas_objetivo.reacciones",
      meta_comentarios: "$metricas_objetivo.comentarios"
    }
  },
  {
    $addFields: {
      cumplimiento_reacciones: {
        $cond: [
          { $gt: ["$meta_reacciones", 0] },
          { $round: [{ $multiply: [{ $divide: ["$reacciones_logradas", "$meta_reacciones"] }, 100] }, 1] },
          0
        ]
      },
      cumplimiento_comentarios: {
        $cond: [
          { $gt: ["$meta_comentarios", 0] },
          { $round: [{ $multiply: [{ $divide: ["$comentarios_logrados", "$meta_comentarios"] }, 100] }, 1] },
          0
        ]
      }
    }
  },
  {
    $project: {
      _id: 1,
      nombre: 1,
      reacciones_logradas: 1,
      comentarios_logrados: 1,
      meta_reacciones: 1,
      meta_comentarios: 1,
      cumplimiento_reacciones: 1,
      cumplimiento_comentarios: 1,
      estado: {
        $switch: {
          branches: [
            {
              case: {
                $and: [
                  { $gte: ["$cumplimiento_reacciones", 100] },
                  { $gte: ["$cumplimiento_comentarios", 100] }
                ]
              },
              then: "Cumplida"
            },
            {
              case: {
                $or: [
                  { $gte: ["$cumplimiento_reacciones", 100] },
                  { $gte: ["$cumplimiento_comentarios", 100] }
                ]
              },
              then: "Parcial"
            }
          ],
          default: "No cumplida"
        }
      }
    }
  },
  {
    $out: "cumplimiento_campanas"
  }
]);

// Limpiar colecciones auxiliares
destDb.publicaciones.drop();
destDb.usuarios.drop();
destDb.campanas.drop();
destDb.reacciones_limpias.drop();
destDb.comentarios.drop();

// -----------------------------------------------------------------------------
// VERIFICACIÓN AUTOMÁTICA
// -----------------------------------------------------------------------------
print("\n=== RESUMEN DE VALIDACIÓN EN contentflow_analitica ===");
print("interacciones_publicacion: " + destDb.interacciones_publicacion.countDocuments() + " docs (esperado: 600)");
print("actividad_usuario:         " + destDb.actividad_usuario.countDocuments() + " docs (esperado: 300)");
print("cumplimiento_campanas:     " + destDb.cumplimiento_campanas.countDocuments() + " docs (esperado: 12)");

const paisesUnicos = destDb.actividad_usuario.distinct("pais");
print("Países normalizados (" + paisesUnicos.length + ", esperado 6): " + JSON.stringify(paisesUnicos));

print("\nDistribución de segmentos de usuario:");
printjson(destDb.actividad_usuario.aggregate([{ $group: { _id: "$segmento", total: { $sum: 1 } } }]).toArray());

print("\nResultados de las 12 campañas:");
printjson(destDb.cumplimiento_campanas.find({}, { nombre: 1, reacciones_logradas: 1, meta_reacciones: 1, cumplimiento_reacciones: 1, comentarios_logrados: 1, meta_comentarios: 1, cumplimiento_comentarios: 1, estado: 1 }).toArray());