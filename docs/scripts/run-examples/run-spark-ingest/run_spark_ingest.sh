EXAMPLES_ROOT=../../../../modules/ROOT/examples
CONNECTOR_VERSION=$(grep -o "exact-connector-version: .\+" ../../../antora.yml | grep -o "\d\+\.\d\+\.\d\+")
SCALA_VERSION=$(grep -o " scala-version: .\+" ../../../antora.yml | grep -o "\d\+\.\d\+")

mkdir -p ingest-example
cd ingest-example

# Copy all files from the docs examples dir
cp $EXAMPLES_ROOT/spark-ingest/* .

python -m venv venv
source venv/bin/activate
python -m pip install neo4j-spark-ingest

$SPARK_HOME/bin/spark-submit \
  --packages org.neo4j.connectors:spark:${CONNECTOR_VERSION}-s_${SCALA_VERSION},org.neo4j.connectors:spark-ingest:${CONNECTOR_VERSION}-s_${SCALA_VERSION} \
  job.py

deactivate