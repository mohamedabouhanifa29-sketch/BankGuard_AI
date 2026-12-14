import hashlib
import pathlib
from urllib.request import urlretrieve

for spec in """io.delta delta-spark_2.13 4.0.0
io.delta delta-storage 4.0.0
org.apache.spark spark-sql-kafka-0-10_2.13 4.0.0
org.apache.spark spark-token-provider-kafka-0-10_2.13 4.0.0
org.apache.kafka kafka-clients 3.9.0
org.apache.commons commons-pool2 2.12.0
org.postgresql postgresql 42.7.5""".splitlines():
    group, artifact, v = spec.split()
    name = f"{artifact}-{v}.jar"
    url = f"https://repo.maven.apache.org/maven2/{group.replace('.', '/')}/{artifact}/{v}/{name}"
    path = pathlib.Path("/usr/local/spark/jars") / name
    urlretrieve(url, path)
    urlretrieve(url + ".sha1", "/tmp/checksum")
    assert (
        hashlib.sha1(path.read_bytes()).hexdigest()
        == open("/tmp/checksum").read().split()[0]
    )
