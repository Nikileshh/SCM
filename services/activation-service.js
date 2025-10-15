require('dotenv').config();
const mongoose = require('mongoose');
const kafka = require('../common/kafkaHelper');
const consumer = kafka.consumer({ groupId: 'activation-group' });
const producer = kafka.producer();
const Application = require('../models/application');
const { v4: uuidv4 } = require('uuid');

async function start() {
  await mongoose.connect(process.env.MONGO_URI);
  await consumer.connect();
  await producer.connect();
  await consumer.subscribe({ topic: 'supplier.audit.completed', fromBeginning: false });

  await consumer.run({
    eachMessage: async ({ message }) => {
      try {
        const payload = JSON.parse(message.value.toString());
        const id = payload.supplier_application_id;
        console.log('ActivationService got', id);

        const app = await Application.findOne({ supplier_application_id: id });
        if (!app) return;

        if (app.audit_result === 'PASSED') {
          app.status = 'ACTIVE';
          app.supplier_id = 'SUP-' + uuidv4().split('-')[0];
          await app.save();

          await producer.send({
            topic: 'supplier.activated',
            messages: [{ key: app.supplier_id, value: JSON.stringify({ supplier_application_id: id, supplier_id: app.supplier_id }) }]
          });
          console.log('Activated', id, '-> supplier_id', app.supplier_id);
        } else {
          console.log('Not activated (audit failed)', id);
        }
      } catch (err) {
        console.error('Activation error', err);
      }
    }
  });
}

start().catch(err => { console.error(err); process.exit(1); });
