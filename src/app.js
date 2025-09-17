const { SNSClient, PublishCommand } = require("@aws-sdk/client-sns");

// Configurar SNS (la región se inyecta desde las variables de entorno de Lambda)
const sns = new SNSClient({ region: process.env.AWS_REGION });
const topicArn = process.env.TOPIC_ARN;

exports.handler = async (event) => {
  console.log("SQS event:", JSON.stringify(event));
 
  for (const record of event.Records) {
    try {
      const body = JSON.parse(record.body);
      const { idApplication, status } = body;

      const message = `La solicitud ${idApplication} ha sido ${status}`;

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
