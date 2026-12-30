// Fake averages, to build the dashboard before the simulator is ready.
const now = new Date();
const currentMinute = Math.floor(now.getTime() / 60000) * 60000;
const usual = { "srv-01": 24.1, "srv-02": 25.3, "srv-03": 23.4 };

for (let i = 0; i < 15; i++) {
  const start = new Date(currentMinute - i * 60000);
  for (const sensor in usual) {
    const hot = sensor === "srv-02" && (i === 4 || i === 5);
    const average = hot ? 34.6 : usual[sensor] + (i % 3) * 0.2;
    const id = sensor + "|" + start.toISOString().replace(".000Z", "Z");
    db.window_averages.replaceOne(
      { _id: id },
      {
        sensor_id: sensor,
        window_start: start,
        avg_temperature_c: Math.round(average * 100) / 100,
        reading_count: i === 0 ? Math.max(1, now.getUTCSeconds()) : 60,
        alert: average > 30,
        updated_at: new Date(Math.min(now.getTime(), start.getTime() + 70000)),
      },
      { upsert: true }
    );
  }
}
print("Documents: " + db.window_averages.countDocuments());