# Kafka Microservices Lab

An interview-prep project scaffold covering the core Java + Spring Boot + Kafka + microservices patterns you'll be asked about. Roughly **70% is built**, ~30% is TODOs designed to force you through the concepts that matter.

**Time budget:** ~4–6 hours end-to-end (setup + all 5 TODOs + reading the talking points doc).

---

## The scenario

A simplified e-commerce order flow:

```
                 ┌────────────────┐
   POST /orders  │ Order Service  │
   ────────────► │  (port 8081)   │─────publishes──────┐
                 └────────────────┘                    │
                          ▲                            ▼
                          │                    ┌───────────────┐
                          │                    │ order.created │  (Kafka topic)
                          │                    └───────┬───────┘
                          │                            │
                          │              ┌─────────────┴──────────────┐
                          │              ▼                            ▼
                          │   ┌──────────────────┐         ┌─────────────────────┐
                          │   │ Inventory Service│         │ Notification Service│
                          │   │   (port 8082)    │         │    (port 8083)      │
                          │   └────────┬─────────┘         └─────────────────────┘
                          │            │
                          │            ├──publishes──► inventory.reserved
                          │            └──publishes──► inventory.failed
                          │                                    │
                          └────────────consumes────────────────┘
                                (closes the Saga loop)
```

You get:
- **Order Service** — REST API to create orders, publishes `OrderCreated`, consumes inventory events to update order status. (Producer complete, consumer has TODOs #1–#2.)
- **Inventory Service** — Consumes `OrderCreated`, checks stock, publishes reserved/failed. (Business logic complete, Kafka wiring has TODOs #3–#5.)
- **Notification Service** — Complete pub-sub example. Reference for how consumer groups differ.
- **API Gateway** — Spring Cloud Gateway. Routes all traffic through port 8090.

---

## Prerequisites (no admin rights needed)

Your corporate laptop has **Java 8 system-wide** and you **can't install anything at admin level**. That's fine — everything below runs in **user space**, scoped to this project folder only. Nothing touches system PATH, JAVA_HOME, or the registry.

- **Java 17** — you've already downloaded a JDK 17 zip/tar and placed it in the project. Good.
- **Maven** — you do NOT need to install Maven at all. This project ships with the **Maven Wrapper** (`mvnw` / `mvnw.cmd`), which downloads and runs the correct Maven version locally the first time you use it — no system install, no admin rights.
- **Docker Desktop** — needed for Kafka. If your corporate laptop doesn't have Docker and you can't install it either, see the "No Docker" fallback at the bottom of this doc.
- **VS Code** with:
  - Extension Pack for Java (Microsoft)
  - Spring Boot Extension Pack (VMware)
  - Lombok Annotations Support (bundled in the Extension Pack)

---

## Setup: corporate-laptop version

### 1. Place JDK 17 correctly

Extract/place your JDK 17 so the folder sits directly in the project root, like:

```
kafka-microservices-lab/
  jdk-17/
    bin/
    lib/
    ...
  order-service/
  inventory-service/
  ...
```

If your folder is named differently (e.g. `jdk-17.0.10`), either rename it to `jdk-17`, or update the path in `.vscode/settings.json` (already included in this project) to match.

Verify the JDK works standalone (this does NOT touch system Java):
```bash
./jdk-17/bin/java -version
```
Should print `17.x`, not 8.

### 2. Open the project in VS Code

```bash
code .
```

The included `.vscode/settings.json` tells VS Code's Java extension to use `./jdk-17` for this workspace only — your system Java 8 stays completely untouched, and other projects you open won't be affected.

**Double check:** open Command Palette → "Java: Configure Java Runtime" — it should show JavaSE-17 pointing at your local `jdk-17` folder and marked as the project JDK.

### 3. Use the Maven Wrapper — no Maven install needed

Every command below uses `./mvnw` (Mac/Linux/Git Bash) or `mvnw.cmd` (Windows cmd/PowerShell) instead of `mvn`. The wrapper:
- Downloads Maven itself into `~/.m2/wrapper` (your user folder, no admin needed) the first time you run it
- Uses whatever `JAVA_HOME` is set in that terminal session

**Set JAVA_HOME for your terminal session** (only lasts for that terminal window — doesn't touch system settings):

Windows (PowerShell):
```powershell
$env:JAVA_HOME = "$PWD\jdk-17"
$env:Path = "$env:JAVA_HOME\bin;$env:Path"
```

Windows (cmd):
```cmd
set JAVA_HOME=%cd%\jdk-17
set PATH=%JAVA_HOME%\bin;%PATH%
```

Mac/Linux/Git Bash:
```bash
export JAVA_HOME="$PWD/jdk-17"
export PATH="$JAVA_HOME/bin:$PATH"
```

Verify:
```bash
java -version      # should show 17.x now, only in this terminal
```

**Tip:** If you use VS Code's integrated terminal, the `.vscode/settings.json` already injects `JAVA_HOME` automatically every time you open a new terminal in this workspace — you may not need to run the export manually. Try `java -version` in a fresh VS Code terminal first; if it already shows 17, skip the export step.

### 4. Start Kafka

```bash
docker compose up -d
docker ps        # should show kafka and kafka-ui containers
```

Open Kafka UI at **http://localhost:8080**.

If Docker isn't available on your laptop either, see "No Docker" fallback below before continuing.

### 5. Build all modules

```bash
./mvnw clean install -DskipTests
```
(Windows: `mvnw.cmd clean install -DskipTests`)

First run will take a few minutes — it's downloading Maven itself plus all dependencies into your user `.m2` folder. No admin rights required for any of this, since `~/.m2` is a user-owned directory.

### 6. Run the services

```bash
./mvnw -pl order-service spring-boot:run
./mvnw -pl inventory-service spring-boot:run
./mvnw -pl notification-service spring-boot:run
./mvnw -pl api-gateway spring-boot:run
```

Or run each `*Application.java` directly from VS Code (Run codelens above `main`) — this uses the JDK 17 you configured in step 2 automatically, no terminal env needed.

You need at least **order-service** + **inventory-service** running to test the flow.

### 7. Try it

```bash
# Through the gateway (or hit port 8081 directly)
curl -X POST http://localhost:8090/api/orders \
  -H "Content-Type: application/json" \
  -d '{"customerId":"CUST-1","productId":"SKU-001","quantity":2,"unitPrice":19.99}'
```

Watch the logs. Check Kafka UI to see the messages flow through topics.

Then check the order status:
```bash
curl http://localhost:8090/api/orders/<orderId>
```

The status will only progress from PENDING → CONFIRMED once you've implemented the TODOs.

---

## The TODOs (in order)

All TODOs are marked with `TODO #N` in code comments. Do them in order:

| # | File | What | Skill |
|---|------|------|-------|
| 1 | `order-service/.../consumer/InventoryEventConsumer.java` | `@KafkaListener` for `InventoryReservedEvent` | Basic consumer wiring |
| 2 | same file | `@KafkaListener` for `InventoryFailedEvent` | Saga compensation |
| 3 | `inventory-service/.../config/KafkaConfig.java` | Retries + DLT wiring | Error handling |
| 4 | `inventory-service/.../producer/InventoryEventProducer.java` | Publish reserved/failed | Producer basics + keys |
| 5 | `inventory-service/.../consumer/OrderEventConsumer.java` | `@KafkaListener` for `OrderCreated` | Wire everything together |

Once all 5 are done, the end-to-end flow works. Try:

1. Order for `SKU-001` qty 2 → CONFIRMED (100 in stock).
2. Order for `SKU-002` qty 100 → CANCELLED (only 5 in stock — triggers your failed handler).
3. Order for `SKU-999` qty 1 → CANCELLED (product not found).

Watch Kafka UI to see the DLT topic populate if you deliberately break something.

---

## No Docker fallback

If Docker Desktop isn't available and you can't install it (common on locked-down corporate laptops):

1. **Ask IT** if a shared/remote Kafka dev instance exists — often faster than fighting the laptop.
2. **Run Kafka as a plain binary** (no Docker, no admin rights): download the Kafka binary distribution (not Docker image) from `kafka.apache.org`, extract it into your project folder same as the JDK, and run it directly with your local JDK 17:
   ```bash
   # From the extracted kafka folder, using your local JDK 17
   export JAVA_HOME="$PWD/../jdk-17"     # adjust path
   bin/kafka-server-start.sh config/kraft/server.properties   # KRaft mode, no Zookeeper needed
   ```
   On Windows use the `.bat` scripts in `bin/windows/`. This is more manual than Docker but still 100% user-space.
3. **Cloud option**: spin up a free-tier Kafka instance (Confluent Cloud has a free tier) and point `spring.kafka.bootstrap-servers` in each `application.yml` at that instead of `localhost:9092`. Good if your corporate network allows outbound HTTPS but blocks Docker.

---

## Version control

A `.gitignore` is included. A few things worth knowing before you `git init`:

- **`jdk-17/` is ignored** — don't commit an entire JDK. If you ever clone this repo onto another machine (or a teammate does), you'll need to re-download JDK 17 and place it in the same spot, since it won't come with the repo.
- **`target/` is ignored** — standard Maven build output, regenerated by `./mvnw clean install`.
- **`.vscode/settings.json` is kept, not ignored** — it's shared config (the JDK path, terminal env injection) that's useful for anyone picking this project up, corporate-laptop constraints and all.
- **The Maven Wrapper (`mvnw`, `mvnw.cmd`, `.mvn/wrapper/`) is tracked**, not ignored — that's the whole point of the wrapper, so a fresh clone can build without anyone installing Maven first.

If you do push this somewhere (even a private repo, just to back it up before an interview), quick start:
```bash
git init
git add .
git commit -m "Initial commit: Kafka microservices interview lab"
```

---

## What to read next

Once the code works, read **`INTERVIEW_PREP.md`** — it walks through every talking point mapped to what you built, plus a "stretch topics" section (Schema Registry/Avro, Kafka transactions/exactly-once, consumer rebalancing) for going a level deeper if you have time. That's the highest-leverage doc in the repo.

---

- **VS Code still shows Java 8 in the status bar**: reload the window (Cmd/Ctrl+Shift+P → "Developer: Reload Window") after adding `.vscode/settings.json`, so the Java extension re-reads the runtime config.
- **`./mvnw` says "Permission denied" (Mac/Linux)**: run `chmod +x mvnw` once.
- **`./mvnw` fails to download Maven — corporate proxy/firewall blocking `repo.maven.apache.org`**: check with IT if a proxy needs to be set. You can point Maven at a proxy via `~/.m2/settings.xml` (user-owned file, no admin needed) — ask your team if the company runs an internal Maven mirror (Nexus/Artifactory), which is common and often required anyway for `pypi`/`npm`/`maven` on corporate machines.
- **`JAVA_HOME` reverts to Java 8 in a new terminal**: expected — the export only lasts for that terminal session. Either re-run the export each time, or rely on the VS Code integrated terminal, which picks it up automatically from `.vscode/settings.json`.
- **`Connection refused` to Kafka**: `docker compose ps` — is Kafka running? Give it 20 seconds after `up`.
- **Consumer never gets messages**: check group.id and topic name; verify in Kafka UI that the topic has messages.
- **Deserialization errors**: `spring.json.trusted.packages` must include `com.lab.events`. Check consumer config.
- **Order stays PENDING**: TODO #1 not implemented, or inventory service isn't running.
- **Lombok red squiggles in VS Code**: enable annotation processing in settings; restart Java language server (Cmd/Ctrl+Shift+P → "Java: Clean Language Server Workbench").
