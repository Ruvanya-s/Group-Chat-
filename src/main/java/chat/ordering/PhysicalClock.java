package chat.ordering;

public class PhysicalClock {

    private final long offsetMillis;

    public PhysicalClock(long offsetMillis) {
        this.offsetMillis = offsetMillis;
    }

    // return current physical time with simulated offset
    public long nowMillis() {
        return applyOffset(System.currentTimeMillis());
    }

    // apply an offset to a given physical timestamp
    public long applyOffset(long actualTimeMillis) {
        return actualTimeMillis + offsetMillis;
    }

    public long getOffsetMillis() {
        return offsetMillis;
    }
}
