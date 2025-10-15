require('dotenv').config();
const express = require('express');
const bodyParser = require('body-parser');
const mongoose = require('mongoose');
const { v4: uuidv4 } = require('uuid');
const kafka = require('../common/kafkaHelper');
const producer = kafka.producer();
const Application = require('../models/application');

async function start() {
  async function connectDB() {
  try {
    await mongoose.connect(process.env.MONGO_URI);
    console.log('✅ MongoDB connected successfully');
  } catch (err) {
    console.error('❌ MongoDB connection error:', err.message);
    process.exit(1); // Optional: exit process if connection fails
  }
}

// Call the function
connectDB();
  await producer.connect();

  const app = express();
  app.use(bodyParser.json());

  app.post('/applications', async (req, res) => {
    try {
      const id = uuidv4();
      const doc = await Application.create({
        supplier_application_id: id,
        companyName: req.body.companyName,
        certifications: req.body.certifications || [],
        components: req.body.components || [],``
        status: 'PENDING_REVIEW'
      });

      // produce event to topic1
      await producer.send({
        topic: 'supplier.application.submitted',
        messages: [{ key: id, value: JSON.stringify({ supplier_application_id: id, companyName: doc.companyName, certifications: doc.certifications, components: doc.components }) }]
      });

      res.status(201).json({ supplier_application_id: id });
    } catch (err) {
      console.error('Error in /applications', err);
      res.status(500).json({ error: err.message });
    }
  });

  const PORT = process.env.PORT || 3000;
  app.listen(PORT, () => console.log(`App Service listening on ${PORT}`));
}

start().catch(err => {
  console.error(err);
  process.exit(1);
});
