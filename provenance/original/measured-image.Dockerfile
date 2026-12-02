FROM trajstore-lookup-alternatives-baselines:v1
COPY trajstore /usr/local/bin/trajstore
ENTRYPOINT ["python"]
