package io.github.gatewayprobe;

import com.fasterxml.jackson.databind.JsonNode;
import com.fazecast.jSerialComm.SerialPort;
import com.fazecast.jSerialComm.SerialPortInvalidPortException;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;

/** Reads a device's log line by line and can type commands to it. */
final class SerialLink implements AutoCloseable {
    private final JsonNode config;
    private final Timeline timeline;
    private Recorder recorder;
    private SerialPort port;
    private volatile boolean closing;

    SerialLink(JsonNode config, Timeline timeline) {
        this.config = config;
        this.timeline = timeline;
    }

    void open() {
        if (port != null) {
            return;
        }
        String name = config.path("port").asText();
        SerialPort opening;
        try {
            opening = SerialPort.getCommPort(name);
        } catch (SerialPortInvalidPortException e) {
            throw new ProbeException("No serial port " + name, e);
        }
        opening.setBaudRate(config.path("baud").asInt(115200));
        opening.setComPortTimeouts(SerialPort.TIMEOUT_READ_SEMI_BLOCKING, 0, 0);
        // On common ESP boards DTR and RTS are wired to reset; leave a running device alone.
        opening.clearDTR();
        opening.clearRTS();
        if (!opening.openPort()) {
            throw new ProbeException("Cannot open serial port " + name + ". It may be in use by another program, or "
                    + "your user may lack permission");
        }
        port = opening;
        recorder = new Recorder();
        Thread reader = new Thread(() -> read(name), "gatewayprobe-serial");
        reader.setDaemon(true);
        reader.start();
    }

    Recorder recorder() {
        return recorder;
    }

    void write(String text) {
        open();
        byte[] bytes = (text + "\n").getBytes(StandardCharsets.UTF_8);
        timeline.add("serial →", text);
        if (port.writeBytes(bytes, bytes.length) != bytes.length) {
            throw new ProbeException("Cannot write to the serial port");
        }
    }

    private void read(String name) {
        try (BufferedReader in = new BufferedReader(
                new InputStreamReader(port.getInputStream(), StandardCharsets.UTF_8))) {
            for (String line = in.readLine(); line != null; line = in.readLine()) {
                if (!line.isBlank()) {
                    timeline.add("serial ←", line);
                    recorder.add(name, line);
                }
            }
        } catch (IOException e) {
            if (!closing) {
                recorder.fail(new ProbeException("Serial port " + name + " stopped: " + e.getMessage(), e));
            }
        }
    }

    @Override
    public void close() {
        closing = true;
        if (port != null) {
            port.closePort();
        }
    }
}
