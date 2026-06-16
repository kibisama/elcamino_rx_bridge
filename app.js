const net = require("net");
const xml2js = require("xml2js");
const mongoose = require("mongoose");
const amqp = require("amqplib");
const cron = require("node-cron");

/** @type {amqp.ConfirmChannel|null} */
let mqChannel = null;
const parser = new xml2js.Parser({ explicitArray: false, trim: true });

const dotenv = require("dotenv");
dotenv.config();
const PORT = process.env.PORT || 2400;
const QUEUE_NAME = "drx_automation";
const DL_EXCHANGE = "backend_dlx_ex";
const DL_ROUTING = "backend_dlq";
const MONGODB_URI = process.env.MONGODB_URI;
const DBNAME = process.env.DBNAME || "elcamino_rx_bridge";
const RABBITMQ_URI = process.env.RABBITMQ_URI;

// ==========================================
// DB Schema
// ==========================================
const mqOutboxSchema = new mongoose.Schema(
  {
    payload: { type: String, required: true },
    status: {
      type: String,
      enum: ["READY", "PROCESSED", "FAILED", "UNPROCESSABLE"],
      default: "READY",
      index: true,
    },
    retryCount: {
      type: Number,
      default: 0,
    },
  },
  { timestamps: true }
);
/**
 * @typedef {object} OutboxSchema
 * @property {string} payload
 * @property {"READY"|"PROCESSED"|"FAILED"|"UNPROCESSABLE"} status
 * @property {number} retryCount
 */
const MqOutbox = mongoose.model("MqOutbox", mqOutboxSchema);

// ==========================================
// Publish MQ
// ==========================================
/**
 * @param {mongoose.HydratedDocument<OutboxSchema>} outboxDoc
 * @returns {Promise<void>}
 */
async function publish(outboxDoc) {
  if (!mqChannel) {
    throw new Error("RabbitMQ channel is not available");
  }
  try {
    mqChannel.sendToQueue(QUEUE_NAME, Buffer.from(outboxDoc.payload), {
      persistent: true,
    });
    await mqChannel.waitForConfirms();
    await MqOutbox.updateOne(
      { _id: outboxDoc._id },
      { $set: { status: "PROCESSED" } }
    );
  } catch (err) {
    console.error(err);
    try {
      if (outboxDoc.retryCount < 4) {
        await MqOutbox.updateOne(
          { _id: outboxDoc._id },
          { $inc: { retryCount: 1 } }
        );
      } else {
        await MqOutbox.updateOne(
          { _id: outboxDoc._id },
          { $inc: { retryCount: 1 }, $set: { status: "FAILED" } }
        );
      }
    } catch (dbErr) {
      console.error(dbErr);
      // throw this error to shut down
      throw dbErr;
    }
  }
}

// ==========================================
// TCP Server
// ==========================================
const server = net.createServer((socket) => {
  socket.setTimeout(30000);
  console.log(
    `[${new Date().toISOString()}] Connection established from ${
      socket.remoteAddress
    }`
  );

  let accumulatedText = "";

  socket.on("data", (data) => (accumulatedText += data.toString("utf8")));

  socket.on("timeout", () => {
    console.warn(`[Timeout] Connection timed out from ${socket.remoteAddress}`);
    socket.destroy();
  });

  socket.on("end", async () => {
    let payload;
    try {
      const result = await parser.parseStringPromise(accumulatedText);
      const {
        ParataRds_Msg: {
          FillData: {
            DispenseData: {
              RxId: rxID,
              RxNumber: rxNumber,
              RefillNumber,
              Action,
              PatientName: {
                FirstName: patientFirstName,
                LastName: patientLastName,
              },
              DrugNDC: drugNDC,
              DispensedDrugName: drugName,
              DispenseQuantity: rxQty,
            },
            RefillsRemaining: refills,
            FillDate: rxDate,
            DaysSupply: daysSupply,
            Sig: sig,
            PatientAddress: {
              Address1: patientStreet,
              City: patientCity,
              State: patientState,
              Zip: patientZip,
            },
            PatientSSN: patientID,
            PatientDOB: patientDOB,
            PatientPhoneNumber: patientPhone,

            PrescriberName: {
              FirstName: prescriberFirstName,
              LastName: prescriberLastName,
            },
            PrescriberDEA: doctorDEA,
            BillingCode: rxStatusFin,
          },
        },
      } = result;
      payload = {
        rxID,
        rxNumber,
        rxDate,
        sig,
        refills,
        rxQty,
        daysSupply,
        rxStatusFin,
        patient: {
          patientID,
          patientFirstName,
          patientLastName,
          patientDOB,
          patientStreet,
          patientCity,
          patientState,
          patientZip,
          patientPhone,
        },
        doctorName: `${prescriberLastName},${prescriberFirstName}`,
        doctorDEA,
        drugName,
        drugNDC,
      };
    } catch (parseErr) {
      return await MqOutbox.create({
        payload: accumulatedText,
        status: "UNPROCESSABLE",
      });
    }

    const stringifiedPayload = JSON.stringify(payload);
    const outboxDoc = new MqOutbox({ payload: stringifiedPayload });
    await outboxDoc.save();
    await publish(outboxDoc);

    console.log("Connection closed");
  });

  socket.on("error", (err) => console.error("Socket Error: ", err));
});

// ==========================================
// Backup Scheduler
// ==========================================
let isSchedulerRunning = false;
function startScheduler() {
  cron.schedule("*/5 * * * *", async () => {
    if (isSchedulerRunning) {
      console.warn("Previous scheduler is still running");
      return;
    }
    isSchedulerRunning = true;
    try {
      const docs = await MqOutbox.find({ status: "READY" });
      if (docs.length > 0) {
        for (const doc of docs) {
          await publish(doc);
        }
      }
    } catch (err) {
      console.error("[Scheduler Error]:", err);
    } finally {
      isSchedulerRunning = false;
    }
  });
}

// ==========================================
// Initialize
// ==========================================
(async () => {
  try {
    await mongoose.connect(MONGODB_URI, { dbName: DBNAME });
    console.log("MongoDB Connected");

    const connection = await amqp.connect(RABBITMQ_URI);
    connection.on("error", (err) => {
      console.error("RabbitMQ Connection Error: ", err);
      process.exit(1);
    });
    mqChannel = await connection.createConfirmChannel();
    await mqChannel.assertQueue(QUEUE_NAME, {
      durable: true,
      arguments: {
        "x-dead-letter-exchange": DL_EXCHANGE,
        "x-dead-letter-routing-key": DL_ROUTING,
      },
    });
    console.log("RabbitMQ Connected");

    server.listen(PORT, "0.0.0.0", () =>
      console.log(`Listening on port ${PORT}...`)
    );
    startScheduler();
  } catch (err) {
    console.error("Initialization Failed: ", err);
    process.exit(1);
  }
})();
