const { SNSClient, PublishCommand } = require("@aws-sdk/client-sns");

// Configurar SNS (la región se inyecta desde las variables de entorno de Lambda)
const sns = new SNSClient({ region: process.env.AWS_REGION });
const topicArn = process.env.TOPIC_ARN;

exports.handler = async (event) => {
  console.log("SQS event:", JSON.stringify(event));

  for (const record of event.Records) {
    try {
      const body = JSON.parse(record.body);
      const { idApplication, status, paymentPlan } = body;

      let message = `La solicitud ${idApplication} ha sido ${status}`;

      if (paymentPlan) {
        message += `\n\nPlan de pagos:\n$`;

        // Construir tabla
        const headers = [
          "Mes",
          "Cuota",
          "Interés",
          "Capital",
          "Saldo Restante",
        ];
        const rows = paymentPlan.map((p) => [
          p.month,
          p.monthlyFee,
          p.rate,
          p.principalPayment,
          p.remininBalance,
        ]);

        // Calcular anchos de columnas
        const colWidths = headers.map((h, i) =>
          Math.max(h.length, ...rows.map((r) => String(r[i]).length))
        );

        // Función para alinear columnas
        const formatRow = (cols) =>
          cols.map((c, i) => String(c).padEnd(colWidths[i])).join(" | ");

        // Armar tabla como string
        const table =
          formatRow(headers) +
          "\n" +
          colWidths.map((w) => "-".repeat(w)).join("-+-") +
          "\n" +
          rows.map((r) => formatRow(r)).join("\n");

        message += `\n${table}`;
      }

      const publishCmd = new PublishCommand({
        TopicArn: topicArn,
        Subject: "Estado de solicitud",
        Message: message,
      });

      await sns.send(publishCmd);
      console.log(`Mensaje enviado a SNS: ${message}`);
    } catch (err) {
      console.error("Error procesando mensaje:", err);
    }
  }

  return { statusCode: 200 };
};
