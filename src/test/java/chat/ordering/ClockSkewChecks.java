package chat.ordering;

public class ClockSkewChecks {
    
    public static void main(String[] args) {
        PhysicalClock normalClock = new PhysicalClock(0);
        PhysicalClock skewedClock = new PhysicalClock(-5000);

        LamportClock nodeA = new LamportClock();
        LamportClock nodeB = new LamportClock();

        // Simulate sending and receiving message 100ms apart
        long actualSendTime = 100000;
        long actualReceiveTime = 100100;

        long sendPhysical = normalClock.applyOffset(actualSendTime);
        long receiveWithoutSkew = normalClock.applyOffset(actualReceiveTime);
        long receivePhysical = skewedClock.applyOffset(actualReceiveTime);

        // Lamport clock rules
        long sendLogical = nodeA.tick();
        long receiveLogical = nodeB.receive(sendLogical);

        // Compare ordering results
        boolean baselineCorrect = sendPhysical < receiveWithoutSkew;
        boolean physicalCorrect = sendPhysical < receivePhysical;
        boolean logicalCorrect = sendLogical < receiveLogical;

        System.out.println("===== Clock Skew Checks =====");

        System.out.println("Physical send time: " + sendPhysical);
        System.out.println("Physical receive time without skew: " + receiveWithoutSkew);
        System.out.println("Physical receive time with skew: " + receivePhysical);

        System.out.println("Logical send time: " + sendLogical);
        System.out.println("Logical receive time: " + receiveLogical);

        System.out.println("Baseline ordering correct: " + baselineCorrect);
        System.out.println("Physical ordering under skew correct: " + physicalCorrect);
        System.out.println("Logical ordering under skew correct: " + logicalCorrect);

        if (!baselineCorrect || physicalCorrect || !logicalCorrect) {
            throw new AssertionError("Unexpected ordering results.");
        }

        System.out.println("Clock skew test passed successfully.");
    }
}
