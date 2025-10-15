require('dotenv').config();
const { Kafka } = require('kafkajs');

const brokers = (process.env.KAFKA_BROKER || 'redpanda:9092').split(',');
const kafka = new Kafka({
  clientId: 'project-gateway',
  brokers
});

module.exports = kafka;
