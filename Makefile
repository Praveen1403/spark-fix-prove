JOBS = p1_skew_join p2_no_broadcast p3_many_partitions p4_few_partitions \
       healthy_rollup healthy_join stubborn_skew
EXEC = docker compose exec -T spark
PYTHON = uv run --no-project --python 3.12 --with zstandard==0.26.0

up:
	docker compose up -d
down:
	docker compose down
data:
	$(EXEC) /opt/spark/bin/spark-submit --master 'local[4]' --driver-memory 2g --conf spark.ui.enabled=false generate.py
# make run JOB=p1_skew_join CONF="--conf spark.sql.adaptive.enabled=true"
run:
	$(EXEC) ./run.sh $(JOB) /tmp/out/$(JOB)-$$(date +%s) $(CONF)
run-all:
	@for j in $(JOBS); do s=$$(date +%s); $(MAKE) -s run JOB=$$j || exit 1; echo "$$j $$(($$(date +%s)-s))s"; done
check:
	$(PYTHON) tests/check_signs.py
# make diagnose JOB=p1_skew_join  (or JOB=path/to/event/log)
diagnose:
	@$(PYTHON) -m sparkprove.cli diagnose $(JOB)
# real Spark runs; need `make up` and a quiet machine. One job takes about 2 minutes, all seven about 17
fix:
	@$(PYTHON) -m sparkprove.cli fix $(JOB)
fix-all:
	@$(PYTHON) -m sparkprove.cli fix $(JOBS)
test:
	$(PYTHON) -m unittest discover -s tests -v
# real Spark runs of a job that misbehaves on purpose, about 4 minutes; needs `make up`
test-spark:
	$(EXEC) /opt/spark/bin/spark-submit --master 'local[4]' --conf spark.ui.enabled=false tests/check_compare.py
	$(PYTHON) tests/check_proof.py
