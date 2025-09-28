package raftAlgorithm;

import java.util.HashMap;
import java.util.Map;

public class StateMachine {
    private final Map<String, String> state;

    public StateMachine() {
        this.state = new HashMap<>();
    }
    public void applyCommand(String command) {
        String[] parts = command.split("=");
        if (parts.length == 2) {
            state.put(parts[0], parts[1]);
            System.out.println("Command was applied: " + command);
        } else {
            System.err.println("Command is invalid: " + command);
        }
    }
    public String getState(String key) {
        return state.get(key);
    }

    public Map<String, String> getAllState() {
        return new HashMap<>(state);
    }
}
