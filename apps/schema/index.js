const sequelize = require("../db/sequelize");
const { DataTypes } = require("sequelize");
const config = require("../db/config");
const {seedAdmin}=require("../shared-seeder/seeders/master.seeder")

const productModel = require("./product")(sequelize, DataTypes);
const inventoryBatchModel = require("./InventoryBatch")(sequelize, DataTypes);
const saleModel = require("./sale")(sequelize, DataTypes);
const saleDetailsModel = require("./SaleDetail")(sequelize, DataTypes);
const userModel = require("./user")(sequelize, DataTypes);

productModel.hasMany(inventoryBatchModel, { foreignKey: "product_id" });
inventoryBatchModel.belongsTo(productModel, { foreignKey: "product_id" });

productModel.hasMany(saleModel, { foreignKey: "product_id" });
saleModel.belongsTo(productModel, { foreignKey: "product_id" });

saleModel.hasMany(saleDetailsModel, { foreignKey: "sale_id" });
saleDetailsModel.belongsTo(saleModel, { foreignKey: "sale_id" });

inventoryBatchModel.hasMany(saleDetailsModel, { foreignKey: "batch_id" });
saleDetailsModel.belongsTo(inventoryBatchModel, { foreignKey: "batch_id" });

async function syncDatabaseIfNeeded() {
  const shouldSync = config.database.sync?.toUpperCase() === "ON";
  const shouldSeed = config.database.seed?.toUpperCase() === "ON";

  if (shouldSync) {
    try {
      console.log("Syncing database schema...");
      await sequelize.sync({ alter: true });
      console.log("Database schema synced!");

      if (shouldSeed) {
        await seedAdmin({userModel}); 
      } else {
        console.log("DB_SEED is OFF — skipping seeding.");
      }
    } catch (err) {
      console.error("Error syncing database:", err);
    }
  } else {
    console.log("DB_SYNC is OFF — skipping schema sync and seeding.");
  }
}

module.exports = {
  sequelize,
  syncDatabaseIfNeeded,
  productModel,
  inventoryBatchModel,
  saleModel,
  saleDetailsModel,
  userModel,
};
