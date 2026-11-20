using System;
using Uroboros;
using Xunit;
using Step = Uroboros.LabVentureDailyReportTask.Step;

// labventure.dailyreport: from 00:05 (Thai), run whenever LabVenture has no saved report for N-1
public sealed class LabVentureDailyScheduleTests
{
    private static TimeSpan T(int h, int m, int s = 0) => new(h, m, s);
    private static Step D(TimeSpan th, bool? saved) => LabVentureDailyReportTask.Decide(th, saved);

    [Fact] public void Before_0005_Waits_Even_If_Not_Saved() => Assert.Equal(Step.Wait, D(T(0, 4, 59), false));
    [Fact] public void At_0005_Not_Saved_Runs() => Assert.Equal(Step.Run, D(T(0, 5), false));
    [Fact] public void Not_Saved_Late_In_Day_Still_Runs() => Assert.Equal(Step.Run, D(T(10, 40), false));
    [Fact] public void Not_Saved_Last_Minute_Runs() => Assert.Equal(Step.Run, D(T(23, 59, 59), false));

    [Fact] public void Saved_Does_Nothing() => Assert.Equal(Step.Done, D(T(0, 30), true));
    [Fact] public void Saved_Late_In_Day_Does_Nothing() => Assert.Equal(Step.Done, D(T(15, 0), true));

    [Fact] public void LabVenture_Unreachable_Waits() => Assert.Equal(Step.Wait, D(T(1, 0), null));
}
