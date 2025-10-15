require('dotenv').config();
const mongoose = require('mongoose');
const kafka = require('../common/kafkaHelper');
const consumer = kafka.consumer({ groupId: 'vetting-group' });
const producer = kafka.producer();
const Application = require('../models/application');

async function start() {
  await mongoose.connect(process.env.MONGO_URI);
  await consumer.connect();
  await producer.connect();
  await consumer.subscribe({ topic: 'supplier.application.submitted', fromBeginning: false });

  await consumer.run({
    eachMessage: async ({ message }) => {
      try {
        const payload = JSON.parse(message.value.toString());
        const id = payload.supplier_application_id;
        console.log('VettingService got', id);

        const app = await Application.findOne({ supplier_application_id: id });
        if (!app) {
          console.warn('Application not found', id);
          return;
        }

        // demo vetting rule: must have at least one certification
        if (app.certifications && app.certifications.length > 0) {
          const auditDate = new Date(Date.now() + 3 * 24 * 3600 * 1000);
          app.status = 'AUDIT_SCHEDULED';
          app.audit_date = auditDate;
          await app.save();

          await producer.send({
            topic: 'supplier.audit.scheduled',
            messages: [{ key: id, value: JSON.stringify({ supplier_application_id: id, audit_date: auditDate.toISOString() }) }]
          });
          console.log('Vetting -> AUDIT_SCHEDULED', id);
        } else {
          app.status = 'REJECTED';
          await app.save();
          console.log('Vetting -> REJECTED', id);
        }
      } catch (err) {
        console.error('Vetting error', err);
      }
    }
  });
}

start().catch(err => { console.error(err); process.exit(1); });
