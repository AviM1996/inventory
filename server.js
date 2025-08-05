const express = require("express");
const cors = require("cors");
const app = express();
// const customRules = require('./apps/validators/customRules'); // ✅ custom rules import
// customRules();

const { syncDatabaseIfNeeded } = require("./apps/schema/index");
const initKafkaConsumers = require("./apps/kafka/initKafkaConsumers");
const config = require("./apps/db/config");
const routes = require("./apps/routes/index");

app.use(cors());
app.use(express.json());
app.use("/api", routes);


const PORT = config.port;

syncDatabaseIfNeeded().then(async () => {
  await initKafkaConsumers();

  app.get("/", (req, res) => {
    res.send(`🚀 Hello from worker`);
  });

  app.listen(PORT, () => {
    console.log(
      `🚀 ${config.appName} Server running at ${config.appName}`
    );
  });
});
