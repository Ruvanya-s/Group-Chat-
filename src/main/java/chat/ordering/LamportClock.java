package chat.ordering;

public class LamportClock {

    private long clock = 0;

    // increment clock for local event
    public synchronized long tick() {
        clock++;
        return clock;
    }
    
    // handle an incoming logical timestamp
    public synchronized long receive(long receivedClock) {
        clock = Math.max(clock, receivedClock) + 1;
        return clock;
    }

    // get current logical time
    public synchronized long getTime() {
        return clock;
    }
}
