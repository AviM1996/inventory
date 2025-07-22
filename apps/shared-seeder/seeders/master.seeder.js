const { adminCredential } = require("../data/index");

const seedAdmin = async () => {
  try {
    const { userModel } = require("../../schema");
    const exists = await userModel.findOne({ where: { userName: "admin" } });

    if (!exists) {
      await userModel.create(adminCredential);
      console.log("Admin user seeded.");
    } else {
      console.log("Admin user already exists. Skipping seeding.");
    }
  } catch (err) {
    console.error("Error while seeding admin user:", err);
  }
};

module.exports = {
  seedAdmin,
};
