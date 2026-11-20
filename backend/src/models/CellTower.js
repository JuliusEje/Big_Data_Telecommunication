import mongoose from 'mongoose';

const cellTowerSchema = new mongoose.Schema(
  {
    _id: String,
    radio: String,
    mcc: Number,
    net: Number,
    area: Number,
    cell: Number,
    lon: Number,
    lat: Number,
    range: Number,
    samples: Number,
    updated: Number,
    createdAt: Date,
    updatedAt: Date,
    location: {
      type: { type: String, enum: ['Point'] },
      coordinates: [Number], // GeoJSON order: [lon, lat]
    },
  },
  { collection: 'cell_towers', versionKey: false },
);

cellTowerSchema.index({ mcc: 1, net: 1 });
cellTowerSchema.index({ location: '2dsphere' });

export default mongoose.model('CellTower', cellTowerSchema);
