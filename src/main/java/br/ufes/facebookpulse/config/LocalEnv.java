package br.ufes.facebookpulse.config;
import java.nio.file.*;
import java.io.IOException;
import java.util.*;
/** Reads .env as data, never executes its contents. Real environment takes priority. */
final class LocalEnv {
    private static final Map<String,String> VALUES = load();
    static String get(String key) { return VALUES.get(key); }
    private static Map<String,String> load() {
        Map<String,String> values = new HashMap<>();
        Path path = Path.of(".env");
        if (!Files.exists(path)) return values;
        try {
            for (String line : Files.readAllLines(path)) {
                line = line.trim();
                if (line.isEmpty() || line.startsWith("#")) continue;
                int index = line.indexOf('=');
                if (index < 1) continue;
                String value = line.substring(index+1).trim();
                if (value.length() >= 2 && ((value.startsWith("\"") && value.endsWith("\"")) ||
                    (value.startsWith("'") && value.endsWith("'")))) value = value.substring(1,value.length()-1);
                values.put(line.substring(0,index).trim(), value);
            }
        } catch (IOException e) { throw new IllegalStateException("Não foi possível ler .env", e); }
        return values;
    }
}
