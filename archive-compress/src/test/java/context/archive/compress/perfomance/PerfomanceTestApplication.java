package context.archive.compress.perfomance;

import context.archive.compress.ArchiveFactory;

public class PerfomanceTestApplication {
    public static void main(String[] args) {
        PerfomanceTestStep[] steps = {
                new PerfomanceTestStep(ArchiveFactory.ArchiveImplementation.ZIP),
                new PerfomanceTestStep(ArchiveFactory.ArchiveImplementation.ZIPJDK),
                new PerfomanceTestStep(ArchiveFactory.ArchiveImplementation.ZIP7Z),
                new PerfomanceTestStep(ArchiveFactory.ArchiveImplementation.ZIP4J)
        };

        for (PerfomanceTestStep step : steps) {
            step.run();
        }
    }
}
