const mongoose = require('mongoose');

const ApplicationSchema = new mongoose.Schema({
  supplier_application_id: { type: String, unique: true, required: true },
  companyName: String,
  certifications: [String],
  components: [String],
  status: {
    type: String,
    enum: ['PENDING_REVIEW','AUDIT_SCHEDULED','AUDIT_PASSED','ACTIVE','REJECTED'],
    default: 'PENDING_REVIEW'
  },
  audit_date: Date,
  audit_result: String,
  supplier_id: String
}, { timestamps: true });

module.exports = mongoose.model('Application', ApplicationSchema);
