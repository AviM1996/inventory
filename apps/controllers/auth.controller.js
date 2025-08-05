const jwt = require("jsonwebtoken");
const { Validator } = require('node-input-validator');
// const registerCustomRules = require('../validators/customRules');
const bcrypt = require("bcrypt");
const { userModel } = require("../schema");
const config = require('../db/config');

// registerCustomRules();


const login = async (req, res) => {

  const v = new Validator(req.body, {
    userName: 'required',
    password: 'required'
  });

  const matched = await v.check();

  if (!matched) {
    return res.status(400).json({
      status: false,
      message: 'Validation failed. Please check the input fields.',
      errors: v.errors
    });
  }
  try {
    const { userName, password } = req.body;

    const user = await userModel.findOne({ where: { userName } });
    if (!user) {
      return res.status(401).json({ message: "Invalid username or password" });
    }

    const isMatch = await bcrypt.compare(password, user.password);
    if (!isMatch) {
      return res.status(401).json({ message: "Invalid username or password" });
    }

    const token = jwt.sign(
      { id: user.id, userName: user.userName },
      config.secret.secretcode,
      { expiresIn: "1h" }
    );

    return res.status(200).json({ message: "Login successful", token });
  } catch (err) {
    return res.status(500).json({ message: "Server error", err });
  }
};

module.exports = { login }