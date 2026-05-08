# Runtime image — JDK 21 with libksctp for SCTP-backed M3UA.
# The JAR must be built ahead of time (mvn -DskipTests package); we don't build
# inside Docker because azrc.az:sigtran lives in a private Maven repo.
FROM harbor.azerconnect.az/infra/openjdk21-lksctp/openjdk21:lksctp

WORKDIR /app

COPY target/azerconnect-cap-simulator-1.0-jar-with-dependencies.jar /app/cap-simulator.jar

# /app/config (configRoot) and /app/logs are bind-mounted at runtime so the same
# image runs both MSC and SCP roles — only the mount target differs.
#
# preferIPv4Stack=true: Docker's default bridge has no IPv6, so the JDK's
# default dual-stack SCTP socket setup hits "setsockopt: Protocol not available"
# on the IPPROTO_IPV6 calls. Forcing AF_INET sidesteps it.
ENTRYPOINT ["java", "-Djava.net.preferIPv4Stack=true", "-DconfigRoot=/app/config", "-jar", "/app/cap-simulator.jar"]
