package chat.ordering;

public class LamportClockChecks {
    
    private static void check(String name, long expected, long actual) {
        if (expected != actual) {
            throw new AssertionError(name + ": expected " + expected + ", but got " + actual);
        }

        System.out.println("PASS: " + name);
    }

    public static void main(String[] args) throws InterruptedException {

        LamportClock a = new LamportClock();
        LamportClock b = new LamportClock();

        check("Initial clock", 0, a.getTime());

        check("Local event", 1, a.tick());

        check("Receive timestamp", 2, b.receive(a.getTime()));

        check("Reply event", 3, b.tick());

        check("Receive reply", 4, a.receive(b.getTime()));

        check("Receive older timestamp", 5, a.receive(1));

        check("Receive larger timestamp", 101, a.receive(100));

        // test concurrent clock updates
        LamportClock concurrentClock = new LamportClock();

        Thread[] workers = new Thread[4];

        for (int i = 0; i < workers.length; i++) {
            workers[i] = new Thread(() -> {
                for (int j = 0; j < 1000; j++) {
                    concurrentClock.tick();
                }
            });

            workers[i].start();
        }

        for (Thread worker : workers) {
            worker.join();
        }

        check("Concurrent clock updates", 4000, concurrentClock.getTime());

        System.out.println("All lamport clock checks passed successfully.");
    }
}
