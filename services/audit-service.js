require('dotenv').config();
const mongoose = require('mongoose');
const kafka = require('../common/kafkaHelper');
const consumer = kafka.consumer({ groupId: 'audit-group' });
const producer = kafka.producer();
const Application = require('../models/application');

async function start() {
  await mongoose.connect(process.env.MONGO_URI);
  await consumer.connect();
  await producer.connect();
  await consumer.subscribe({ topic: 'supplier.audit.scheduled', fromBeginning: false });

  await consumer.run({
    eachMessage: async ({ message }) => {
      try {
        const payload = JSON.parse(message.value.toString());
        const id = payload.supplier_application_id;
        console.log('AuditService got', id);

        const app = await Application.findOne({ supplier_application_id: id });
        if (!app) return;

        // simulate audit: pass if companyName length > 3 or random
        const passed = (app.companyName && app.companyName.length > 3) || Math.random() > 0.2;

        app.audit_result = passed ? 'PASSED' : 'FAILED';
        app.status = passed ? 'AUDIT_PASSED' : 'REJECTED';
        await app.save();

        await producer.send({
          topic: 'supplier.audit.completed',
          messages: [{ key: id, value: JSON.stringify({ supplier_application_id: id, audit_result: app.audit_result }) }]
        });
        console.log('Audit ->', app.audit_result, id);
      } catch (err) {
        console.error('Audit error', err);
      }
    }
  });
}

start().catch(err => { console.error(err); process.exit(1); });
