import axios from "axios";
import ZKLib from "node-zklib"; // librería para conectar con relojes ZKTeco

async function enviarMarcacionesBatch(marcaciones) {
  const batchSize = 1000;
  for (let i = 0; i < marcaciones.length; i += batchSize) {
    const batch = marcaciones.slice(i, i + batchSize);
    try {
      const res = await axios.post("https://apiasistencias.dbusinessaqp.com/marcaciones/batch", batch);
      console.log(`📤 Lote ${i / batchSize + 1}: ${res.data.inserted} registros insertados`);
    } catch (err) {
      console.error("❌ Error enviando lote:", err.message);
    }
  }
}

async function main() {
  const response = await axios.get("https://apiasistencias.dbusinessaqp.com/relojes");
  const relojes = response.data;
  console.log(`🕒 Se encontraron ${relojes.length} relojes.`);
  for (const reloj of relojes) {
    console.log(`Conectando a ${reloj.nombre} (${reloj.ip})...`);
    const zk = new ZKLib(reloj.ip, 4370, 10000, 4000);

    try {
      await zk.createSocket();
      const logs = await zk.getAttendances();

      const marcaciones = logs.data.map(l => ({
        dni: l.id,
        fecha_hora: l.timestamp,
        estado: l.state,
        reloj_ip: reloj.ip,
      }));

      await enviarMarcacionesBatch(marcaciones);
      await zk.disconnect();
    } catch (err) {
      console.error(`❌ Error con ${reloj.nombre}:`, err.message);
    }
  }
}

main();