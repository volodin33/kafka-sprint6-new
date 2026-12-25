namespace KafkaApp.Messages;

public readonly record struct TelemetrySample(byte DeviceId, ushort Spo2X10, byte HeartRate, bool Alarm)
{
    private const int NormalMinSpo2X10 = 900;
    private const int NormalMinHeartRate = 50;
    private const int NormalMaxHeartRate = 100;

    public static TelemetrySample FromReading(byte deviceId, ushort spo2X10, byte heartRate,
        double alarmSpo2Below, int alarmHeartRateBelow, int alarmHeartRateAbove) =>
        new(deviceId, spo2X10, heartRate,
            spo2X10 / 10.0 < alarmSpo2Below || heartRate < alarmHeartRateBelow || heartRate > alarmHeartRateAbove);

    public static TelemetrySample Next(byte deviceId, double alarmSpo2Below, int alarmHeartRateBelow, int alarmHeartRateAbove)
    {
        var random = Random.Shared;
        var spo2 = random.Next(NormalMinSpo2X10, 1001);
        var pulse = random.Next(NormalMinHeartRate, NormalMaxHeartRate + 1);

        // 5% low SpO2, 5% pulse outside the configured alarm thresholds.
        switch (random.Next(20))
        {
            case 0:
                var maxLowSpo2X10 = (int)(alarmSpo2Below * 10);
                spo2 = random.Next(Math.Max(1, maxLowSpo2X10 - 100), Math.Max(2, maxLowSpo2X10));
                break;
            case 1:
                pulse = random.Next(2) == 0
                    ? random.Next(Math.Max(1, alarmHeartRateBelow - 10), Math.Max(2, alarmHeartRateBelow))
                    : random.Next(alarmHeartRateAbove + 1, Math.Min(256, alarmHeartRateAbove + 11));
                break;
        }

        return FromReading(deviceId, (ushort)spo2, (byte)pulse, alarmSpo2Below, alarmHeartRateBelow, alarmHeartRateAbove);
    }
}
