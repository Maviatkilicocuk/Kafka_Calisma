const { Kafka } = require("kafkajs");

const log_data = require("./system-log.json")

createProducer();

async function createProducer() {
  try {
    const kafka = new Kafka({
      clientId: "kafka_enver_calisma",
      brokers: ["localhost:9092"],
    });

    const producer = kafka.producer();
    console.log("Producer'a bağlanılıyor...");
    await producer.connect();
    console.log("Producer'a bağlanıldı.");

    let messages = log_data.map(item => {
      return {
        value : JSON.stringify(item),
        partition : item.type == "system" ? 0 : 1
      }
    })
    const message_result = await producer.send({
      topic: "LogStoreTopic",
      messages: messages
    });

    console.log("Gönderim işlemi başarılı.", JSON.stringify(message_result));
    await producer.disconnect();
  } catch (error) {
    console.log("Bir hata oluştu.", error);
  } finally {
    process.exit(0);
  }
}
