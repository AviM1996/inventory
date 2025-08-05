require('dotenv').config({ silent: true });
const { Sequelize } = require('sequelize');
const config = require('./config'); // assuming this is where your config file is

// console.log(config.kafka)
const dbConfig = config.database;
const poolConfig = config.pool;

const sequelize = new Sequelize(
  dbConfig.database,
  dbConfig.username,
  dbConfig.password,
  {
    host: dbConfig.host,
    port: dbConfig.port,
    dialect: dbConfig.dialect,
    logging: dbConfig.logging ? console.log : false,
    pool: {
      max: parseInt(poolConfig.max) || 5,
      min: parseInt(poolConfig.min) || 0,
      acquire: parseInt(poolConfig.acquire) || 30000,
      idle: parseInt(poolConfig.idle) || 10000,
    },
  }
);

module.exports = sequelize;
