import axios from "axios";
import ZKLib from "node-zklib";
import Database from "better-sqlite3";

// 1. Inicializar base de datos local
const db = new Database('asistencias.db');

// Crear tabla con clave primaria compuesta para evitar duplicados
db.exec(`
  CREATE TABLE IF NOT EXISTS marcaciones (
    dni TEXT,
    fecha_hora TEXT,
    reloj_ip TEXT,
    procesado INTEGER DEFAULT 0,
    PRIMARY KEY (dni, fecha_hora, reloj_ip)
  )
`);

async function enviarMarcacionesPendientes() {
  // Leer solo los que no han sido enviados
  const pendientes = db.prepare('SELECT * FROM marcaciones WHERE procesado = 0').all();

  if (pendientes.length === 0) {
    console.log("✅ No hay marcaciones nuevas para enviar a la API.");
    return;
  }

  console.log(`🚀 Enviando ${pendientes.length} marcaciones pendientes a la API...`);

  const batchSize = 1000;
  const updateStmt = db.prepare('UPDATE marcaciones SET procesado = 1 WHERE dni = ? AND fecha_hora = ? AND reloj_ip = ?');

  for (let i = 0; i < pendientes.length; i += batchSize) {
    const batch = pendientes.slice(i, i + batchSize);

    // Mapear al formato que espera tu API
    const payload = batch.map(m => ({
      dni: m.dni,
      fecha_hora: m.fecha_hora,
      estado: 0,
      reloj_ip: m.reloj_ip
    }));

    try {
      const res = await axios.post(
        "https://apiasistencias.peruviandress.com/marcaciones/batch",
        payload,
        { headers: { "Content-Type": "application/json" } }
      );

      console.log(`📤 Lote ${i / batchSize + 1}: Registros aceptados por la API`);

      // Marcar como procesados en SQLite DENTRO de una transacción (muy rápido)
      const marcarProcesados = db.transaction((marcacionesEnviadas) => {
        for (const m of marcacionesEnviadas) {
          updateStmt.run(m.dni, m.fecha_hora, m.reloj_ip);
        }
      });

      marcarProcesados(batch);

    } catch (err) {
      console.error(`❌ Error enviando lote a la API:`, err.message);
      console.log("⚠️ Se detiene el envío. Los registros no se marcaron como procesados y se reintentarán en la próxima ejecución.");
      break; // Salimos del for loop para no marcar registros que fallaron
    }
  }
}

async function conectarReloj(reloj, intentos = 3) {
  for (let i = 0; i < intentos; i++) {
    console.log(`🔄 Intento ${i + 1}/${intentos} conectando a ${reloj.nombre} (${reloj.ip})...`);

    const zk = new ZKLib(reloj.ip, 4370, 15000, 8000);

    try {
      await zk.createSocket();
      await new Promise(resolve => setTimeout(resolve, 1000));
      console.log(`✅ Conectado a ${reloj.nombre}`);

      const logs = await zk.getAttendances();

      if (!logs || !logs.data || logs.data.length === 0) {
        console.log(`⚠️ No hay registros en ${reloj.nombre}`);
        await zk.disconnect();
        return;
      }
      console.log(`📅 Rango recibido: Desde ${logs.data[0]?.recordTime} hasta ${logs.data[logs.data.length - 1]?.recordTime}`);
      // 2. Guardar en SQLite en lugar de enviar directamente
      const insertStmt = db.prepare(`
        INSERT OR IGNORE INTO marcaciones (dni, fecha_hora, reloj_ip, procesado) 
        VALUES (?, ?, ?, 0)
      `);

      /*const guardarEnBD = db.transaction((marcaciones) => {
        let nuevas = 0;
        for (const l of marcaciones) {
          const fechaHora = new Date(l.recordTime).toISOString().slice(0, 19).replace("T", " ");
          const info = insertStmt.run(l.deviceUserId, fechaHora, reloj.ip);
          if (info.changes > 0) nuevas++; // changes > 0 significa que no era duplicado
        }
        return nuevas;
      });*/

      const guardarEnBD = db.transaction((marcaciones) => {
        let nuevas = 0;
        for (const l of marcaciones) {
          try {
            const dateObj = new Date(l.recordTime);

            // Validar que la fecha sea correcta antes de intentar parsear
            if (isNaN(dateObj.getTime())) {
              console.warn(`⚠️ Fecha inválida ignorada (DNI ${l.deviceUserId}): ${l.recordTime}`);
              continue; // Saltamos este registro y continuamos con el resto
            }

            const fechaHora = dateObj.toISOString().slice(0, 19).replace("T", " ");
            const info = insertStmt.run(l.deviceUserId, fechaHora, reloj.ip);

            if (info.changes > 0) nuevas++;
          } catch (err) {
            console.error(`❌ Error aislando registro de DNI ${l.deviceUserId}:`, err.message);
          }
        }
        return nuevas;
      });

      const nuevasInsertadas = guardarEnBD(logs.data);
      console.log(`💾 Reloj ${reloj.nombre}: Se leyeron ${logs.data.length} registros. ${nuevasInsertadas} eran nuevos y se guardaron localmente.`);

      await zk.disconnect();
      return;

    } catch (err) {
      console.error(`❌ Error en intento ${i + 1} con ${reloj.nombre}:`, err.message);
      try { await zk.disconnect(); } catch (e) { }

      if (i < intentos - 1) {
        console.log(`⏳ Esperando 3 segundos...`);
        await new Promise(resolve => setTimeout(resolve, 3000));
      }
    }
  }
  console.error(`❌ No se pudo conectar a ${reloj.nombre} después de ${intentos} intentos`);
}

async function main() {
  try {
    const response = await axios.get("https://apiasistencias.peruviandress.com/relojes");
    const relojes = response.data;

    console.log(`🕒 Se encontraron ${relojes.length} relojes.\n`);

    // 1. Extraer datos de todos los relojes y guardarlos en SQLite
    for (const reloj of relojes) {
      await conectarReloj(reloj);
      console.log("----------------------------------------");
    }

    // 2. Enviar los datos que faltan procesar a la API
    console.log("\n📡 Iniciando sincronización con la API...");
    await enviarMarcacionesPendientes();

    console.log("\n✅ Proceso completado");

  } catch (err) {
    console.error("❌ Error general:", err.message);
  }
}

main();