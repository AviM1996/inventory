require("dotenv").config();

const config = {
  appName: process.env.APP_NAME || "Inventory Management System",
  port: process.env.SERVER_PORT || 8080,
  database: {
    host: process.env.DB_HOST || "localhost",
    username: process.env.DB_USER || "postgres",
    port: process.env.DB_PORT || "3306",
    password: process.env.DB_PASSWORD || "",
    database: process.env.DB_NAME || "inventory",
    dialect: process.env.DB_DIALECT || "postgres",
    logging: process.env.DB_DEBUG?.toUpperCase() === "YES",
    sync: process.env.DB_SYNC || "OFF",
    seed: process.env.DB_SEED || "OFF",
  },
  pool: {
    max: process.env.DB_POOL_MAX || 5,
    min: process.env.DB_POOL_MIN || 0,
    acquire: process.env.DB_POOL_ACQUIRE || 30000,
    idle: process.env.DB_POOL_IDLE || 10000,
  },
  kafka: {
    broker: process.env.KAFKA_BROKER,
    topic: process.env.KAFKA_TOPIC,
  },
  secret: {
    secretcode: process.env.jwtSecret,
  },
};

module.exports = config;
