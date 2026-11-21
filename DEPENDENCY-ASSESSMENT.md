# Runtime dependency assessment

Historical assessment of the earlier Boot 3 baseline and its immediate change;
this is not current dependency inventory or review security evidence. References
to the "current tree" below refer to the tree at the time of that assessment.

Baseline commit: `551b1a190bd0060bf262939d5ee46d70e6555792`; assessed 2026-11-19. The factory security collector resolved Maven compile/runtime transitives and queried OSV; test, provided and build-plugin dependencies were excluded. A clean policy result does not mean no vulnerabilities: all listed baseline findings were covered by the existing hub allowlist. Package presence is not proof an affected code path is reachable. Scanner coverage is not proof of absence of unknown vulnerabilities.

## Selected advisory and change

[GHSA-j288-q9x7-2f5v / CVE-2025-48924](https://github.com/advisories/GHSA-j288-q9x7-2f5v) affects `org.apache.commons:commons-lang3` 3.0 through 3.17.0; the advisory identifies 3.18.0 as fixed. OSV reports severity 6.5. Long input to `ClassUtils.getClass` can cause uncontrolled recursion and a `StackOverflowError`; reachability in this demo has not been established. Order resolves 3.17.0 via springdoc → swagger-core-jakarta; inventory and payment do not resolve this package. The order dependency-management override resolves 3.18.0; it does not add a direct application dependency.

The two Spring MVC findings have a higher reported severity (9.8) but OSV lists no 6.2 fixed version; the listed 7.0.9 fix does not preserve Boot 3. Unlike those, Commons Lang has a fixed 3.x release available, with the same Java 8 minimum as 3.17.0 per the [Apache release history](https://commons.apache.org/proper/commons-lang/changes.html), compatible with the repository’s Java 21. This is a smaller change than the other shared higher-severity library candidates; numerical scores alone do not establish exploitability. Release history and passing suites support compatibility, not a guarantee of all binary compatibility or unchanged behavior. The advisory and release history were accessed 2026-11-19.

## Reproduction and validation

Run the following from each service directory (choose a writable output path outside the checkout). The baseline requires checking out the baseline commit separately; the current tree yields 3.18.0 in order and no Commons Lang in the other services.

```sh
./mvnw -B -ntp org.apache.maven.plugins:maven-dependency-plugin:3.8.1:tree -Dscope=runtime -DoutputType=json -DoutputFile=/tmp/runtime-tree.json
```

All three registered `./mvnw -q test` suites passed on 2026-11-19 after the override, including existing order price MVC and payment decimal workflow tests. Spring Boot remains 3.5.16. The independently produced review security evidence remains the acceptance authority; the baseline collection is not a substitute.

## Baseline findings and inventories

The following are resolved coordinates and versions, not dependency paths. Findings are OSV-reported version matches, not confirmed reachable exploits. Each inventory includes compile/runtime transitive dependencies; service root artifacts are omitted. Outstanding findings below are not claimed fixed.

### inventory-service

Baseline findings:
- `at.yawk.lz4:lz4-java` GHSA-343h-94h5-c4wr (severity 3.7) — outstanding.
- `at.yawk.lz4:lz4-java` GHSA-4v53-57pg-c464 (severity 5.3) — outstanding.
- `at.yawk.lz4:lz4-java` GHSA-6cx8-rjf8-pr8g (severity 5.3) — outstanding.
- `at.yawk.lz4:lz4-java` GHSA-gm45-99xc-r7wv (severity 5.3) — outstanding.
- `at.yawk.lz4:lz4-java` GHSA-mcr4-qmvw-px4g (severity 7.3) — outstanding.
- `at.yawk.lz4:lz4-java` GHSA-xx22-p4ch-683r (severity 6.5) — outstanding.
- `com.fasterxml.jackson.core:jackson-core` GHSA-7hhh-6rmp-j9qf (severity 7.5) — outstanding.
- `com.fasterxml.jackson.core:jackson-core` GHSA-p6pp-m3f8-5c89 (severity 7.5) — outstanding.
- `com.fasterxml.jackson.core:jackson-databind` GHSA-5gvw-p9qm-jgwh (severity 6.5) — outstanding.
- `com.fasterxml.jackson.core:jackson-databind` GHSA-5jmj-h7xm-6q6v (severity 5.3) — outstanding.
- `com.fasterxml.jackson.core:jackson-databind` GHSA-cxp5-3px4-pw24 (severity 7.5) — outstanding.
- `com.fasterxml.jackson.core:jackson-databind` GHSA-gx83-3vf8-gh7j (severity 5.6) — outstanding.
- `com.fasterxml.jackson.core:jackson-databind` GHSA-mhm7-754m-9p8w (severity 6.5) — outstanding.
- `com.fasterxml.jackson.core:jackson-databind` GHSA-q4xh-88c3-wmh7 (severity 7.5) — outstanding.
- `com.fasterxml.jackson.core:jackson-databind` GHSA-vvgp-rfg2-7rr6 (severity 5.3) — outstanding.
- `com.fasterxml.jackson.core:jackson-databind` GHSA-wjgm-6hv5-3cvf (severity 5.3) — outstanding.
- `com.fasterxml.jackson.core:jackson-databind` GHSA-wv8q-qhhj-9h54 (severity 7.5) — outstanding.
- `org.apache.logging.log4j:log4j-api` GHSA-qv9r-c865-cp47 (severity 6.3) — outstanding.
- `org.springframework:spring-webmvc` GHSA-j9f9-w8pj-32f8 (severity 9.8) — outstanding.
- `org.springframework:spring-webmvc` GHSA-pc63-qcmh-9cmg (severity 9.8) — outstanding.
- `org.xerial.snappy:snappy-java` GHSA-gwq9-9ffj-mvrv (severity 7.5) — outstanding.
- `org.xerial.snappy:snappy-java` GHSA-q233-g92q-qxp6 (severity 7.5) — outstanding.
- `org.xerial.snappy:snappy-java` GHSA-xqrx-qh46-34m7 (severity 5.9) — outstanding.

Baseline runtime inventory:

```
at.yawk.lz4:lz4-java:1.10.1
com.fasterxml.jackson.core:jackson-annotations:2.21
com.fasterxml.jackson.core:jackson-core:2.21.4
com.fasterxml.jackson.core:jackson-databind:2.21.4
com.fasterxml.jackson.datatype:jackson-datatype-jdk8:2.21.4
com.fasterxml.jackson.datatype:jackson-datatype-jsr310:2.21.4
com.fasterxml.jackson.module:jackson-module-parameter-names:2.21.4
com.github.luben:zstd-jni:1.5.6-4
com.h2database:h2:2.3.232
io.micrometer:micrometer-commons:1.15.12
io.micrometer:micrometer-observation:1.15.12
jakarta.annotation:jakarta.annotation-api:2.1.1
org.apache.kafka:kafka-clients:3.9.2
org.apache.logging.log4j:log4j-api:2.24.3
org.apache.logging.log4j:log4j-to-slf4j:2.24.3
org.apache.tomcat.embed:tomcat-embed-core:10.1.59
org.apache.tomcat.embed:tomcat-embed-el:10.1.59
org.apache.tomcat.embed:tomcat-embed-websocket:10.1.59
org.slf4j:jul-to-slf4j:2.0.18
org.slf4j:slf4j-api:2.0.18
org.springframework.boot:spring-boot:3.5.16
org.springframework.boot:spring-boot-autoconfigure:3.5.16
org.springframework.boot:spring-boot-starter:3.5.16
org.springframework.boot:spring-boot-starter-json:3.5.16
org.springframework.boot:spring-boot-starter-logging:3.5.16
org.springframework.boot:spring-boot-starter-tomcat:3.5.16
org.springframework.boot:spring-boot-starter-web:3.5.16
org.springframework.kafka:spring-kafka:3.3.16
org.springframework.retry:spring-retry:2.0.13
org.springframework:spring-aop:6.2.19
org.springframework:spring-beans:6.2.19
org.springframework:spring-context:6.2.19
org.springframework:spring-expression:6.2.19
org.springframework:spring-messaging:6.2.19
org.springframework:spring-tx:6.2.19
org.springframework:spring-web:6.2.19
org.springframework:spring-webmvc:6.2.19
org.xerial.snappy:snappy-java:1.1.10.5
org.yaml:snakeyaml:2.4
```

### order-service

Baseline findings:
- `at.yawk.lz4:lz4-java` GHSA-343h-94h5-c4wr (severity 3.7) — outstanding.
- `at.yawk.lz4:lz4-java` GHSA-4v53-57pg-c464 (severity 5.3) — outstanding.
- `at.yawk.lz4:lz4-java` GHSA-6cx8-rjf8-pr8g (severity 5.3) — outstanding.
- `at.yawk.lz4:lz4-java` GHSA-gm45-99xc-r7wv (severity 5.3) — outstanding.
- `at.yawk.lz4:lz4-java` GHSA-mcr4-qmvw-px4g (severity 7.3) — outstanding.
- `at.yawk.lz4:lz4-java` GHSA-xx22-p4ch-683r (severity 6.5) — outstanding.
- `com.fasterxml.jackson.core:jackson-core` GHSA-7hhh-6rmp-j9qf (severity 7.5) — outstanding.
- `com.fasterxml.jackson.core:jackson-core` GHSA-p6pp-m3f8-5c89 (severity 7.5) — outstanding.
- `com.fasterxml.jackson.core:jackson-databind` GHSA-5gvw-p9qm-jgwh (severity 6.5) — outstanding.
- `com.fasterxml.jackson.core:jackson-databind` GHSA-5jmj-h7xm-6q6v (severity 5.3) — outstanding.
- `com.fasterxml.jackson.core:jackson-databind` GHSA-cxp5-3px4-pw24 (severity 7.5) — outstanding.
- `com.fasterxml.jackson.core:jackson-databind` GHSA-gx83-3vf8-gh7j (severity 5.6) — outstanding.
- `com.fasterxml.jackson.core:jackson-databind` GHSA-mhm7-754m-9p8w (severity 6.5) — outstanding.
- `com.fasterxml.jackson.core:jackson-databind` GHSA-q4xh-88c3-wmh7 (severity 7.5) — outstanding.
- `com.fasterxml.jackson.core:jackson-databind` GHSA-vvgp-rfg2-7rr6 (severity 5.3) — outstanding.
- `com.fasterxml.jackson.core:jackson-databind` GHSA-wjgm-6hv5-3cvf (severity 5.3) — outstanding.
- `com.fasterxml.jackson.core:jackson-databind` GHSA-wv8q-qhhj-9h54 (severity 7.5) — outstanding.
- `org.apache.commons:commons-lang3` GHSA-j288-q9x7-2f5v (severity 6.5) — selected for remediation.
- `org.apache.logging.log4j:log4j-api` GHSA-qv9r-c865-cp47 (severity 6.3) — outstanding.
- `org.springframework:spring-webmvc` GHSA-j9f9-w8pj-32f8 (severity 9.8) — outstanding.
- `org.springframework:spring-webmvc` GHSA-pc63-qcmh-9cmg (severity 9.8) — outstanding.
- `org.xerial.snappy:snappy-java` GHSA-gwq9-9ffj-mvrv (severity 7.5) — outstanding.
- `org.xerial.snappy:snappy-java` GHSA-q233-g92q-qxp6 (severity 7.5) — outstanding.
- `org.xerial.snappy:snappy-java` GHSA-xqrx-qh46-34m7 (severity 5.9) — outstanding.

Baseline runtime inventory:

```
at.yawk.lz4:lz4-java:1.10.1
com.fasterxml.jackson.core:jackson-annotations:2.21
com.fasterxml.jackson.core:jackson-core:2.21.4
com.fasterxml.jackson.core:jackson-databind:2.21.4
com.fasterxml.jackson.dataformat:jackson-dataformat-yaml:2.21.4
com.fasterxml.jackson.datatype:jackson-datatype-jdk8:2.21.4
com.fasterxml.jackson.datatype:jackson-datatype-jsr310:2.21.4
com.fasterxml.jackson.module:jackson-module-parameter-names:2.21.4
com.fasterxml:classmate:1.7.3
com.github.luben:zstd-jni:1.5.6-4
com.h2database:h2:2.3.232
io.micrometer:micrometer-commons:1.15.12
io.micrometer:micrometer-observation:1.15.12
io.swagger.core.v3:swagger-annotations-jakarta:2.2.47
io.swagger.core.v3:swagger-core-jakarta:2.2.47
io.swagger.core.v3:swagger-models-jakarta:2.2.47
jakarta.annotation:jakarta.annotation-api:2.1.1
jakarta.validation:jakarta.validation-api:3.0.2
org.apache.commons:commons-lang3:3.17.0
org.apache.kafka:kafka-clients:3.9.2
org.apache.logging.log4j:log4j-api:2.24.3
org.apache.logging.log4j:log4j-to-slf4j:2.24.3
org.apache.tomcat.embed:tomcat-embed-core:10.1.59
org.apache.tomcat.embed:tomcat-embed-el:10.1.59
org.apache.tomcat.embed:tomcat-embed-websocket:10.1.59
org.hibernate.validator:hibernate-validator:8.0.3.Final
org.jboss.logging:jboss-logging:3.6.3.Final
org.jspecify:jspecify:1.0.0
org.slf4j:jul-to-slf4j:2.0.18
org.slf4j:slf4j-api:2.0.18
org.springdoc:springdoc-openapi-starter-common:2.8.17
org.springdoc:springdoc-openapi-starter-webmvc-api:2.8.17
org.springdoc:springdoc-openapi-starter-webmvc-ui:2.8.17
org.springframework.boot:spring-boot:3.5.16
org.springframework.boot:spring-boot-autoconfigure:3.5.16
org.springframework.boot:spring-boot-starter:3.5.16
org.springframework.boot:spring-boot-starter-json:3.5.16
org.springframework.boot:spring-boot-starter-logging:3.5.16
org.springframework.boot:spring-boot-starter-tomcat:3.5.16
org.springframework.boot:spring-boot-starter-validation:3.5.16
org.springframework.boot:spring-boot-starter-web:3.5.16
org.springframework.kafka:spring-kafka:3.3.16
org.springframework.retry:spring-retry:2.0.13
org.springframework:spring-aop:6.2.19
org.springframework:spring-beans:6.2.19
org.springframework:spring-context:6.2.19
org.springframework:spring-expression:6.2.19
org.springframework:spring-messaging:6.2.19
org.springframework:spring-tx:6.2.19
org.springframework:spring-web:6.2.19
org.springframework:spring-webmvc:6.2.19
org.webjars:swagger-ui:5.32.2
org.webjars:webjars-locator-lite:1.1.3
org.xerial.snappy:snappy-java:1.1.10.5
org.yaml:snakeyaml:2.4
```

### payment-service

Baseline findings:
- `at.yawk.lz4:lz4-java` GHSA-343h-94h5-c4wr (severity 3.7) — outstanding.
- `at.yawk.lz4:lz4-java` GHSA-4v53-57pg-c464 (severity 5.3) — outstanding.
- `at.yawk.lz4:lz4-java` GHSA-6cx8-rjf8-pr8g (severity 5.3) — outstanding.
- `at.yawk.lz4:lz4-java` GHSA-gm45-99xc-r7wv (severity 5.3) — outstanding.
- `at.yawk.lz4:lz4-java` GHSA-mcr4-qmvw-px4g (severity 7.3) — outstanding.
- `at.yawk.lz4:lz4-java` GHSA-xx22-p4ch-683r (severity 6.5) — outstanding.
- `com.fasterxml.jackson.core:jackson-core` GHSA-7hhh-6rmp-j9qf (severity 7.5) — outstanding.
- `com.fasterxml.jackson.core:jackson-core` GHSA-p6pp-m3f8-5c89 (severity 7.5) — outstanding.
- `com.fasterxml.jackson.core:jackson-databind` GHSA-5gvw-p9qm-jgwh (severity 6.5) — outstanding.
- `com.fasterxml.jackson.core:jackson-databind` GHSA-5jmj-h7xm-6q6v (severity 5.3) — outstanding.
- `com.fasterxml.jackson.core:jackson-databind` GHSA-cxp5-3px4-pw24 (severity 7.5) — outstanding.
- `com.fasterxml.jackson.core:jackson-databind` GHSA-gx83-3vf8-gh7j (severity 5.6) — outstanding.
- `com.fasterxml.jackson.core:jackson-databind` GHSA-mhm7-754m-9p8w (severity 6.5) — outstanding.
- `com.fasterxml.jackson.core:jackson-databind` GHSA-q4xh-88c3-wmh7 (severity 7.5) — outstanding.
- `com.fasterxml.jackson.core:jackson-databind` GHSA-vvgp-rfg2-7rr6 (severity 5.3) — outstanding.
- `com.fasterxml.jackson.core:jackson-databind` GHSA-wjgm-6hv5-3cvf (severity 5.3) — outstanding.
- `com.fasterxml.jackson.core:jackson-databind` GHSA-wv8q-qhhj-9h54 (severity 7.5) — outstanding.
- `org.apache.logging.log4j:log4j-api` GHSA-qv9r-c865-cp47 (severity 6.3) — outstanding.
- `org.springframework:spring-webmvc` GHSA-j9f9-w8pj-32f8 (severity 9.8) — outstanding.
- `org.springframework:spring-webmvc` GHSA-pc63-qcmh-9cmg (severity 9.8) — outstanding.
- `org.xerial.snappy:snappy-java` GHSA-gwq9-9ffj-mvrv (severity 7.5) — outstanding.
- `org.xerial.snappy:snappy-java` GHSA-q233-g92q-qxp6 (severity 7.5) — outstanding.
- `org.xerial.snappy:snappy-java` GHSA-xqrx-qh46-34m7 (severity 5.9) — outstanding.

Baseline runtime inventory:

```
at.yawk.lz4:lz4-java:1.10.1
com.fasterxml.jackson.core:jackson-annotations:2.21
com.fasterxml.jackson.core:jackson-core:2.21.4
com.fasterxml.jackson.core:jackson-databind:2.21.4
com.fasterxml.jackson.datatype:jackson-datatype-jdk8:2.21.4
com.fasterxml.jackson.datatype:jackson-datatype-jsr310:2.21.4
com.fasterxml.jackson.module:jackson-module-parameter-names:2.21.4
com.github.luben:zstd-jni:1.5.6-4
com.h2database:h2:2.3.232
io.micrometer:micrometer-commons:1.15.12
io.micrometer:micrometer-observation:1.15.12
jakarta.annotation:jakarta.annotation-api:2.1.1
org.apache.kafka:kafka-clients:3.9.2
org.apache.logging.log4j:log4j-api:2.24.3
org.apache.logging.log4j:log4j-to-slf4j:2.24.3
org.apache.tomcat.embed:tomcat-embed-core:10.1.59
org.apache.tomcat.embed:tomcat-embed-el:10.1.59
org.apache.tomcat.embed:tomcat-embed-websocket:10.1.59
org.slf4j:jul-to-slf4j:2.0.18
org.slf4j:slf4j-api:2.0.18
org.springframework.boot:spring-boot:3.5.16
org.springframework.boot:spring-boot-autoconfigure:3.5.16
org.springframework.boot:spring-boot-starter:3.5.16
org.springframework.boot:spring-boot-starter-json:3.5.16
org.springframework.boot:spring-boot-starter-logging:3.5.16
org.springframework.boot:spring-boot-starter-tomcat:3.5.16
org.springframework.boot:spring-boot-starter-web:3.5.16
org.springframework.kafka:spring-kafka:3.3.16
org.springframework.retry:spring-retry:2.0.13
org.springframework:spring-aop:6.2.19
org.springframework:spring-beans:6.2.19
org.springframework:spring-context:6.2.19
org.springframework:spring-expression:6.2.19
org.springframework:spring-messaging:6.2.19
org.springframework:spring-tx:6.2.19
org.springframework:spring-web:6.2.19
org.springframework:spring-webmvc:6.2.19
org.xerial.snappy:snappy-java:1.1.10.5
org.yaml:snakeyaml:2.4
```
