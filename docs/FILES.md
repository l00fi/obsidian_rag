# Файл: .\.env.example

```
CORE_CONF_fs_defaultFS=hdfs://namenode:9000
HDFS_CONF_dfs_replication=1

# Spark + Hive runtime
SPARK_APP_NAME=rag-doc-ingestion
SPARK_WAREHOUSE_DIR=hdfs://namenode:9000/user/hive/warehouse
SPARK_DEFAULT_FS=hdfs://namenode:9000
HIVE_METASTORE_URIS=thrift://hive-metastore:9083

# Source documents
RAW_DOCS_GLOB=/opt/spark/data/raw/docs/*.txt

# DE table paths
HDFS_BRONZE_PATH=hdfs://namenode:9000/rag/bronze/docs
HDFS_BRONZE_QUARANTINE_PATH=hdfs://namenode:9000/rag/bronze/quarantine
HDFS_SILVER_PATH=hdfs://namenode:9000/rag/silver/chunks
HDFS_MANIFEST_PATH=hdfs://namenode:9000/rag/system/manifest
HDFS_DOC_REGISTRY_PATH=hdfs://namenode:9000/rag/system/doc_registry
HDFS_RUN_AUDIT_PATH=hdfs://namenode:9000/rag/system/run_audit
HDFS_RUN_STEPS_PATH=hdfs://namenode:9000/rag/system/run_steps
HDFS_DQ_PATH=hdfs://namenode:9000/rag/system/dq_metrics
HDFS_CHECKPOINT_PATH=hdfs://namenode:9000/rag/system/checkpoints

# DE policy config (JSON file in jobs/)
DE_POLICY_CONFIG_PATH=/opt/spark/jobs/de_policy_config.json

# RAG indexing controls
QDRANT_URL=http://qdrant:6333
QDRANT_COLLECTION=rag_chunks
VECTOR_SIZE=16

```

----------------------------------------

# Файл: .\.gitignore

```
.env
__pycache__/
*.pyc

```

----------------------------------------

# Файл: .\docker-compose.yml

```
services:
  namenode:
    image: bde2020/hadoop-namenode:2.0.0-hadoop3.2.1-java8
    container_name: namenode
    restart: unless-stopped
    environment:
      - CLUSTER_NAME=rag-lab
      - CORE_CONF_fs_defaultFS=hdfs://namenode:9000
    env_file:
      - .env
    ports:
      - "9870:9870"
      - "9000:9000"
    volumes:
      - namenode_data:/hadoop/dfs/name

  datanode:
    image: bde2020/hadoop-datanode:2.0.0-hadoop3.2.1-java8
    container_name: datanode
    restart: unless-stopped
    environment:
      - CORE_CONF_fs_defaultFS=hdfs://namenode:9000
      - SERVICE_PRECONDITION=namenode:9870
    env_file:
      - .env
    ports:
      - "9864:9864"
    volumes:
      - datanode_data:/hadoop/dfs/data

  hive-metastore-postgresql:
    image: bde2020/hive-metastore-postgresql:2.3.0
    container_name: hive-metastore-postgresql
    restart: unless-stopped
    environment:
      - POSTGRES_USER=hive
      - POSTGRES_PASSWORD=hive
      - POSTGRES_DB=metastore
    ports:
      - "5432:5432"

  hive-metastore:
    image: bde2020/hive:2.3.2-postgresql-metastore
    container_name: hive-metastore
    restart: unless-stopped
    environment:
      - CORE_CONF_fs_defaultFS=hdfs://namenode:9000
      - HIVE_SITE_CONF_datanucleus_autoCreateSchema=true
      - HIVE_SITE_CONF_datanucleus_schema_autoCreateAll=true
      - HIVE_SITE_CONF_datanucleus_schema_autoCreateTables=true
      - HIVE_SITE_CONF_hive_metastore_schema_verification=false
      - SERVICE_PRECONDITION=namenode:9870 datanode:9864 hive-metastore-postgresql:5432
    ports:
      - "9083:9083"
    command: /opt/hive/bin/hive --service metastore

  hive-server:
    image: bde2020/hive:2.3.2-postgresql-metastore
    container_name: hive-server
    restart: unless-stopped
    environment:
      - HIVE_CORE_CONF_javax_jdo_option_ConnectionURL=jdbc:postgresql://hive-metastore-postgresql:5432/metastore
      - SERVICE_PRECONDITION=hive-metastore:9083
    ports:
      - "10000:10000"
      - "10002:10002"
    command: /opt/hive/bin/hiveserver2

  spark:
    image: apache/spark:3.5.1
    container_name: spark
    restart: unless-stopped
    command: ["/bin/bash", "-lc", "tail -f /dev/null"]
    env_file:
      - .env
    ports:
      - "8080:8080"
      - "7077:7077"
    volumes:
      - ./jobs:/opt/spark/jobs
      - ./data:/opt/spark/data

  minio:
    image: minio/minio:latest
    container_name: minio
    restart: unless-stopped
    command: server /data --console-address ":9001"
    environment:
      - MINIO_ROOT_USER=minio
      - MINIO_ROOT_PASSWORD=minio123
    ports:
      - "9001:9001"
      - "9010:9000"
    volumes:
      - minio_data:/data

  qdrant:
    image: qdrant/qdrant:v1.9.2
    container_name: qdrant
    restart: unless-stopped
    ports:
      - "6333:6333"
      - "6334:6334"
    volumes:
      - qdrant_data:/qdrant/storage

volumes:
  namenode_data:
  datanode_data:
  minio_data:
  qdrant_data:

```

----------------------------------------

# Файл: .\README.md

```
# Lightweight Hadoop/Hive/PySpark RAG Lab

## Что внутри

- `HDFS` (NameNode + DataNode): хранение parquet-слоёв (`bronze/silver`).
- `Hive Metastore + HiveServer2`: SQL-метаданные и доступ к таблицам.
- `Spark 3.5` (PySpark): ETL/ingestion job.
- `MinIO` (S3-совместимое хранилище): эмуляция object storage для raw/staging.
- `Qdrant`: векторная база для RAG retrieval.

## Архитектура (production-like DE)

1. Новые документы попадают в `data/raw/docs/*.txt` (локально).
2. Entry-point `jobs/ingest_docs.py` запускает DE-пайплайн `jobs/de_pipeline.py`.
3. Валидирует DQ (empty/too_short/too_long), невалидные записи уходят в quarantine.
4. Считает инкремент по `doc_signature` через `rag.processed_doc_manifest` (идемпотентный повторный запуск).
5. Ведёт `doc_registry`: фиксирует `upsert/delete` события и актуальное состояние по `source_path`.
6. Обрабатывает update/delete: удаляет старые чанки документа из Qdrant перед upsert.
7. Пишет новые документы в `bronze`, чанки в `silver`.
8. Ведёт observability: `run_audit`, `run_steps`, `dq_metrics`, `checkpoints`.

## Быстрый старт

1) Подготовить env:

```bash
cp .env.example .env
```

2) Поднять инфраструктуру:

```bash
docker compose up -d
```

3) Проверить сервисы:

- HDFS UI: [http://localhost:9870](http://localhost:9870)
- Spark UI: [http://localhost:8080](http://localhost:8080)
- MinIO Console: [http://localhost:9001](http://localhost:9001) (`minio / minio123`)
- Qdrant: [http://localhost:6333](http://localhost:6333)

4) Запустить ingestion job:

```bash
docker exec -it spark bash -lc "/opt/spark/bin/spark-submit /opt/spark/jobs/ingest_docs.py"
```

Инфраструктурные параметры берутся из `.env`, а DE policy controls — из `jobs/de_policy_config.json`.

5) Проверить, что таблицы доступны через Spark SQL (Hive metastore):

```bash
docker exec -it spark bash -lc "/opt/spark/bin/spark-sql -e \"SHOW DATABASES; SHOW TABLES IN rag; SELECT COUNT(*) FROM rag.silver_chunks;\""
```

6) Проверить run audit и DQ-метрики:

```bash
docker exec -it spark bash -lc "/opt/spark/bin/spark-sql -e \"SELECT run_id,status,raw_docs_seen,new_docs,chunks_loaded FROM rag.pipeline_run_audit ORDER BY finished_at DESC LIMIT 10; SELECT run_id,metric_name,metric_value FROM rag.pipeline_dq_metrics ORDER BY measured_at DESC LIMIT 20;\""
```

7) Проверить operational таблицы (production-like):

```bash
docker exec -it spark bash -lc "/opt/spark/bin/spark-sql -e \"SELECT source_path,is_active,event_type,changed_at FROM rag.doc_registry ORDER BY changed_at DESC LIMIT 20; SELECT run_id,step_name,status,started_at,finished_at FROM rag.pipeline_run_steps ORDER BY finished_at DESC LIMIT 30; SELECT checkpoint_name,checkpoint_value,updated_at FROM rag.pipeline_checkpoints ORDER BY updated_at DESC LIMIT 10;\""
```

## Полезные сценарии практики

- **Инкрементальная загрузка:** добавляй новые `.txt` в `data/raw/docs` и повторяй job.
- **Update/Delete semantics:** измени текст существующего `.txt` или удали файл и проверь `doc_registry` + изменения в Qdrant.
- **Схема/партиционирование:** добавь поля (`doc_type`, `dt`) и сделай partitioned table.
- **Data quality:** проверь пустые документы, дубликаты, длину чанков.
- **Оркестрация:** добавь запуск через cron/Airflow (позже, когда нужен следующий уровень).
- **Обогащение embedding:** замени `deterministic_vector` на локальную модель (`sentence-transformers`) при наличии ресурсов.

## Ограничения этого стенда

- Не для нагрузки/HA/безопасности production.
- Hive + HDFS здесь в single-node стиле.
- Векторизация intentionally упрощена для скорости и минимальных требований к ноутбуку.

## Структура

- `docker-compose.yml` — вся инфраструктура.
- `jobs/ingest_docs.py` — совместимый entry-point, просто запускает DE-пайплайн.
- `jobs/de_pipeline.py` — DE-оркестрация: DQ/quarantine, incremental manifest, delete/update semantics, audit.
- `jobs/rag_text_processor.py` — ML/RAG модуль: chunking, векторизация, Qdrant upsert/delete.
- `jobs/de_policy_config.json` — отдельный конфиг DE policy controls (DQ пороги, chunking, retries).
- `data/raw/docs/*.txt` — входные документы.
```

----------------------------------------

# Файл: .\script.py

```
import os

def merge_files_to_md(source_folder, output_file_path):
    # Получаем абсолютный путь к итоговому файлу, чтобы скрипт случайно не прочитал его самого
    abs_output_path = os.path.abspath(output_file_path)
    
    with open(output_file_path, 'w', encoding='utf-8') as outfile:
        # os.walk рекурсивно обходит все папки и подпапки
        for root, dirs, files in os.walk(source_folder):
            for file in files:
                file_path = os.path.join(root, file)
                
                # Пропускаем сам выходной файл, если он создается в этой же папке
                if os.path.abspath(file_path) == abs_output_path:
                    continue
                
                try:
                    # Открываем исходный файл для чтения
                    # errors='ignore' поможет пропустить бинарные символы, если попадутся нетекстовые файлы
                    with open(file_path, 'r', encoding='utf-8', errors='ignore') as infile:
                        content = infile.read()
                        
                        # Записываем заголовок (путь к файлу)
                        outfile.write(f"# Файл: {file_path}\n\n")
                        
                        # Помещаем содержимое в блок кода, чтобы сохранить форматирование
                        outfile.write("```\n")
                        outfile.write(content)
                        outfile.write("\n```\n\n")
                        outfile.write("-" * 40 + "\n\n") # Разделитель
                        
                        print(f"Успешно добавлен: {file_path}")
                        
                except Exception as e:
                    print(f"Ошибка при чтении файла {file_path}: {e}")

# === НАСТРОЙКИ ===
# Укажите путь к папке, которую нужно прочитать ('.' означает текущую папку)
source_directory = '.' 

# Укажите имя итогового файла
output_filename = 'result.md'

# Запуск
merge_files_to_md(source_directory, output_filename)
print(f"\nГотово! Все файлы объединены в {output_filename}")
```

----------------------------------------

# Файл: .\.git\COMMIT_EDITMSG

```
rag init

```

----------------------------------------

# Файл: .\.git\config

```
[core]
	repositoryformatversion = 0
	filemode = false
	bare = false
	logallrefupdates = true
	symlinks = false
	ignorecase = true
[remote "origin"]
	url = https://github.com/l00fi/obsidian_rag.git
	fetch = +refs/heads/*:refs/remotes/origin/*
[branch "main"]
	remote = origin
	merge = refs/heads/main
	vscode-merge-base = origin/main
[branch "rag"]
	vscode-merge-base = origin/main
	remote = origin
	merge = refs/heads/rag

```

----------------------------------------

# Файл: .\.git\description

```
Unnamed repository; edit this file 'description' to name the repository.

```

----------------------------------------

# Файл: .\.git\HEAD

```
ref: refs/heads/rag

```

----------------------------------------

# Файл: .\.git\index

```
DIRC      it21it21                    xt,oV7.* .env.example      it21it21                     T0z^Ѿia	:}$ 
.gitignore        it21it
                    Vк\=J*1 	README.md it20it20                     eqFM_!+e data/raw/docs/doc1.txt    it20it20                     ж,=߶SNNUƙ{H data/raw/docs/doc2.txt    it20it20                    ֌Rȹ0ЮrcІ` docker-compose.yml        it20it20                    F:yIlYo޺Ϸ docs/ML_ENGINEER_GUIDE.md it20it20                    QPLP2|`mn{J jobs/de_pipeline.py       it20it20                     +\$ly
pOo3H: jobs/de_policy_config.json        it22vit22v                    NsE%x9i jobs/ingest_docs.py       it22vit22v                    $4@EvoWܳ jobs/rag_text_processor.py        it22vit22v                     Bv*8X#|g jobs/requirements.txt     TREE    12 3
Jdb/~data 2 1

̏P듲^"!*!raw 2 1
_c#L T 7N`zAdocs 2 0

[lҍ]بǆwNϙdocs 1 0
JXQEV6$jobs 5 0
dM4ѴN*Tt찜:We_&Xv
```

----------------------------------------

# Файл: .\.git\packed-refs

```
# pack-refs with: peeled fully-peeled sorted 
38bc8ff0c50ad87baa4ff9e039aad38a870ec62d refs/remotes/origin/main

```

----------------------------------------

# Файл: .\.git\hooks\applypatch-msg.sample

```
#!/bin/sh
#
# An example hook script to check the commit log message taken by
# applypatch from an e-mail message.
#
# The hook should exit with non-zero status after issuing an
# appropriate message if it wants to stop the commit.  The hook is
# allowed to edit the commit message file.
#
# To enable this hook, rename this file to "applypatch-msg".

. git-sh-setup
commitmsg="$(git rev-parse --git-path hooks/commit-msg)"
test -x "$commitmsg" && exec "$commitmsg" ${1+"$@"}
:

```

----------------------------------------

# Файл: .\.git\hooks\commit-msg.sample

```
#!/bin/sh
#
# An example hook script to check the commit log message.
# Called by "git commit" with one argument, the name of the file
# that has the commit message.  The hook should exit with non-zero
# status after issuing an appropriate message if it wants to stop the
# commit.  The hook is allowed to edit the commit message file.
#
# To enable this hook, rename this file to "commit-msg".

# Uncomment the below to add a Signed-off-by line to the message.
# Doing this in a hook is a bad idea in general, but the prepare-commit-msg
# hook is more suited to it.
#
# SOB=$(git var GIT_AUTHOR_IDENT | sed -n 's/^\(.*>\).*$/Signed-off-by: \1/p')
# grep -qs "^$SOB" "$1" || echo "$SOB" >> "$1"

# This example catches duplicate Signed-off-by lines.

test "" = "$(grep '^Signed-off-by: ' "$1" |
	 sort | uniq -c | sed -e '/^[ 	]*1[ 	]/d')" || {
	echo >&2 Duplicate Signed-off-by lines.
	exit 1
}

```

----------------------------------------

# Файл: .\.git\hooks\fsmonitor-watchman.sample

```
#!/usr/bin/perl

use strict;
use warnings;
use IPC::Open2;

# An example hook script to integrate Watchman
# (https://facebook.github.io/watchman/) with git to speed up detecting
# new and modified files.
#
# The hook is passed a version (currently 2) and last update token
# formatted as a string and outputs to stdout a new update token and
# all files that have been modified since the update token. Paths must
# be relative to the root of the working tree and separated by a single NUL.
#
# To enable this hook, rename this file to "query-watchman" and set
# 'git config core.fsmonitor .git/hooks/query-watchman'
#
my ($version, $last_update_token) = @ARGV;

# Uncomment for debugging
# print STDERR "$0 $version $last_update_token\n";

# Check the hook interface version
if ($version ne 2) {
	die "Unsupported query-fsmonitor hook version '$version'.\n" .
	    "Falling back to scanning...\n";
}

my $git_work_tree = get_working_dir();

my $retry = 1;

my $json_pkg;
eval {
	require JSON::XS;
	$json_pkg = "JSON::XS";
	1;
} or do {
	require JSON::PP;
	$json_pkg = "JSON::PP";
};

launch_watchman();

sub launch_watchman {
	my $o = watchman_query();
	if (is_work_tree_watched($o)) {
		output_result($o->{clock}, @{$o->{files}});
	}
}

sub output_result {
	my ($clockid, @files) = @_;

	# Uncomment for debugging watchman output
	# open (my $fh, ">", ".git/watchman-output.out");
	# binmode $fh, ":utf8";
	# print $fh "$clockid\n@files\n";
	# close $fh;

	binmode STDOUT, ":utf8";
	print $clockid;
	print "\0";
	local $, = "\0";
	print @files;
}

sub watchman_clock {
	my $response = qx/watchman clock "$git_work_tree"/;
	die "Failed to get clock id on '$git_work_tree'.\n" .
		"Falling back to scanning...\n" if $? != 0;

	return $json_pkg->new->utf8->decode($response);
}

sub watchman_query {
	my $pid = open2(\*CHLD_OUT, \*CHLD_IN, 'watchman -j --no-pretty')
	or die "open2() failed: $!\n" .
	"Falling back to scanning...\n";

	# In the query expression below we're asking for names of files that
	# changed since $last_update_token but not from the .git folder.
	#
	# To accomplish this, we're using the "since" generator to use the
	# recency index to select candidate nodes and "fields" to limit the
	# output to file names only. Then we're using the "expression" term to
	# further constrain the results.
	my $last_update_line = "";
	if (substr($last_update_token, 0, 1) eq "c") {
		$last_update_token = "\"$last_update_token\"";
		$last_update_line = qq[\n"since": $last_update_token,];
	}
	my $query = <<"	END";
		["query", "$git_work_tree", {$last_update_line
			"fields": ["name"],
			"expression": ["not", ["dirname", ".git"]]
		}]
	END

	# Uncomment for debugging the watchman query
	# open (my $fh, ">", ".git/watchman-query.json");
	# print $fh $query;
	# close $fh;

	print CHLD_IN $query;
	close CHLD_IN;
	my $response = do {local $/; <CHLD_OUT>};

	# Uncomment for debugging the watch response
	# open ($fh, ">", ".git/watchman-response.json");
	# print $fh $response;
	# close $fh;

	die "Watchman: command returned no output.\n" .
	"Falling back to scanning...\n" if $response eq "";
	die "Watchman: command returned invalid output: $response\n" .
	"Falling back to scanning...\n" unless $response =~ /^\{/;

	return $json_pkg->new->utf8->decode($response);
}

sub is_work_tree_watched {
	my ($output) = @_;
	my $error = $output->{error};
	if ($retry > 0 and $error and $error =~ m/unable to resolve root .* directory (.*) is not watched/) {
		$retry--;
		my $response = qx/watchman watch "$git_work_tree"/;
		die "Failed to make watchman watch '$git_work_tree'.\n" .
		    "Falling back to scanning...\n" if $? != 0;
		$output = $json_pkg->new->utf8->decode($response);
		$error = $output->{error};
		die "Watchman: $error.\n" .
		"Falling back to scanning...\n" if $error;

		# Uncomment for debugging watchman output
		# open (my $fh, ">", ".git/watchman-output.out");
		# close $fh;

		# Watchman will always return all files on the first query so
		# return the fast "everything is dirty" flag to git and do the
		# Watchman query just to get it over with now so we won't pay
		# the cost in git to look up each individual file.
		my $o = watchman_clock();
		$error = $output->{error};

		die "Watchman: $error.\n" .
		"Falling back to scanning...\n" if $error;

		output_result($o->{clock}, ("/"));
		$last_update_token = $o->{clock};

		eval { launch_watchman() };
		return 0;
	}

	die "Watchman: $error.\n" .
	"Falling back to scanning...\n" if $error;

	return 1;
}

sub get_working_dir {
	my $working_dir;
	if ($^O =~ 'msys' || $^O =~ 'cygwin') {
		$working_dir = Win32::GetCwd();
		$working_dir =~ tr/\\/\//;
	} else {
		require Cwd;
		$working_dir = Cwd::cwd();
	}

	return $working_dir;
}

```

----------------------------------------

# Файл: .\.git\hooks\post-update.sample

```
#!/bin/sh
#
# An example hook script to prepare a packed repository for use over
# dumb transports.
#
# To enable this hook, rename this file to "post-update".

exec git update-server-info

```

----------------------------------------

# Файл: .\.git\hooks\pre-applypatch.sample

```
#!/bin/sh
#
# An example hook script to verify what is about to be committed
# by applypatch from an e-mail message.
#
# The hook should exit with non-zero status after issuing an
# appropriate message if it wants to stop the commit.
#
# To enable this hook, rename this file to "pre-applypatch".

. git-sh-setup
precommit="$(git rev-parse --git-path hooks/pre-commit)"
test -x "$precommit" && exec "$precommit" ${1+"$@"}
:

```

----------------------------------------

# Файл: .\.git\hooks\pre-commit.sample

```
#!/bin/sh
#
# An example hook script to verify what is about to be committed.
# Called by "git commit" with no arguments.  The hook should
# exit with non-zero status after issuing an appropriate message if
# it wants to stop the commit.
#
# To enable this hook, rename this file to "pre-commit".

if git rev-parse --verify HEAD >/dev/null 2>&1
then
	against=HEAD
else
	# Initial commit: diff against an empty tree object
	against=$(git hash-object -t tree /dev/null)
fi

# If you want to allow non-ASCII filenames set this variable to true.
allownonascii=$(git config --type=bool hooks.allownonascii)

# Redirect output to stderr.
exec 1>&2

# Cross platform projects tend to avoid non-ASCII filenames; prevent
# them from being added to the repository. We exploit the fact that the
# printable range starts at the space character and ends with tilde.
if [ "$allownonascii" != "true" ] &&
	# Note that the use of brackets around a tr range is ok here, (it's
	# even required, for portability to Solaris 10's /usr/bin/tr), since
	# the square bracket bytes happen to fall in the designated range.
	test $(git diff-index --cached --name-only --diff-filter=A -z $against |
	  LC_ALL=C tr -d '[ -~]\0' | wc -c) != 0
then
	cat <<\EOF
Error: Attempt to add a non-ASCII file name.

This can cause problems if you want to work with people on other platforms.

To be portable it is advisable to rename the file.

If you know what you are doing you can disable this check using:

  git config hooks.allownonascii true
EOF
	exit 1
fi

# If there are whitespace errors, print the offending file names and fail.
exec git diff-index --check --cached $against --

```

----------------------------------------

# Файл: .\.git\hooks\pre-merge-commit.sample

```
#!/bin/sh
#
# An example hook script to verify what is about to be committed.
# Called by "git merge" with no arguments.  The hook should
# exit with non-zero status after issuing an appropriate message to
# stderr if it wants to stop the merge commit.
#
# To enable this hook, rename this file to "pre-merge-commit".

. git-sh-setup
test -x "$GIT_DIR/hooks/pre-commit" &&
        exec "$GIT_DIR/hooks/pre-commit"
:

```

----------------------------------------

# Файл: .\.git\hooks\pre-push.sample

```
#!/bin/sh

# An example hook script to verify what is about to be pushed.  Called by "git
# push" after it has checked the remote status, but before anything has been
# pushed.  If this script exits with a non-zero status nothing will be pushed.
#
# This hook is called with the following parameters:
#
# $1 -- Name of the remote to which the push is being done
# $2 -- URL to which the push is being done
#
# If pushing without using a named remote those arguments will be equal.
#
# Information about the commits which are being pushed is supplied as lines to
# the standard input in the form:
#
#   <local ref> <local oid> <remote ref> <remote oid>
#
# This sample shows how to prevent push of commits where the log message starts
# with "WIP" (work in progress).

remote="$1"
url="$2"

zero=$(git hash-object --stdin </dev/null | tr '[0-9a-f]' '0')

while read local_ref local_oid remote_ref remote_oid
do
	if test "$local_oid" = "$zero"
	then
		# Handle delete
		:
	else
		if test "$remote_oid" = "$zero"
		then
			# New branch, examine all commits
			range="$local_oid"
		else
			# Update to existing branch, examine new commits
			range="$remote_oid..$local_oid"
		fi

		# Check for WIP commit
		commit=$(git rev-list -n 1 --grep '^WIP' "$range")
		if test -n "$commit"
		then
			echo >&2 "Found WIP commit in $local_ref, not pushing"
			exit 1
		fi
	fi
done

exit 0

```

----------------------------------------

# Файл: .\.git\hooks\pre-rebase.sample

```
#!/bin/sh
#
# Copyright (c) 2006, 2008 Junio C Hamano
#
# The "pre-rebase" hook is run just before "git rebase" starts doing
# its job, and can prevent the command from running by exiting with
# non-zero status.
#
# The hook is called with the following parameters:
#
# $1 -- the upstream the series was forked from.
# $2 -- the branch being rebased (or empty when rebasing the current branch).
#
# This sample shows how to prevent topic branches that are already
# merged to 'next' branch from getting rebased, because allowing it
# would result in rebasing already published history.

publish=next
basebranch="$1"
if test "$#" = 2
then
	topic="refs/heads/$2"
else
	topic=`git symbolic-ref HEAD` ||
	exit 0 ;# we do not interrupt rebasing detached HEAD
fi

case "$topic" in
refs/heads/??/*)
	;;
*)
	exit 0 ;# we do not interrupt others.
	;;
esac

# Now we are dealing with a topic branch being rebased
# on top of master.  Is it OK to rebase it?

# Does the topic really exist?
git show-ref -q "$topic" || {
	echo >&2 "No such branch $topic"
	exit 1
}

# Is topic fully merged to master?
not_in_master=`git rev-list --pretty=oneline ^master "$topic"`
if test -z "$not_in_master"
then
	echo >&2 "$topic is fully merged to master; better remove it."
	exit 1 ;# we could allow it, but there is no point.
fi

# Is topic ever merged to next?  If so you should not be rebasing it.
only_next_1=`git rev-list ^master "^$topic" ${publish} | sort`
only_next_2=`git rev-list ^master           ${publish} | sort`
if test "$only_next_1" = "$only_next_2"
then
	not_in_topic=`git rev-list "^$topic" master`
	if test -z "$not_in_topic"
	then
		echo >&2 "$topic is already up to date with master"
		exit 1 ;# we could allow it, but there is no point.
	else
		exit 0
	fi
else
	not_in_next=`git rev-list --pretty=oneline ^${publish} "$topic"`
	/usr/bin/perl -e '
		my $topic = $ARGV[0];
		my $msg = "* $topic has commits already merged to public branch:\n";
		my (%not_in_next) = map {
			/^([0-9a-f]+) /;
			($1 => 1);
		} split(/\n/, $ARGV[1]);
		for my $elem (map {
				/^([0-9a-f]+) (.*)$/;
				[$1 => $2];
			} split(/\n/, $ARGV[2])) {
			if (!exists $not_in_next{$elem->[0]}) {
				if ($msg) {
					print STDERR $msg;
					undef $msg;
				}
				print STDERR " $elem->[1]\n";
			}
		}
	' "$topic" "$not_in_next" "$not_in_master"
	exit 1
fi

<<\DOC_END

This sample hook safeguards topic branches that have been
published from being rewound.

The workflow assumed here is:

 * Once a topic branch forks from "master", "master" is never
   merged into it again (either directly or indirectly).

 * Once a topic branch is fully cooked and merged into "master",
   it is deleted.  If you need to build on top of it to correct
   earlier mistakes, a new topic branch is created by forking at
   the tip of the "master".  This is not strictly necessary, but
   it makes it easier to keep your history simple.

 * Whenever you need to test or publish your changes to topic
   branches, merge them into "next" branch.

The script, being an example, hardcodes the publish branch name
to be "next", but it is trivial to make it configurable via
$GIT_DIR/config mechanism.

With this workflow, you would want to know:

(1) ... if a topic branch has ever been merged to "next".  Young
    topic branches can have stupid mistakes you would rather
    clean up before publishing, and things that have not been
    merged into other branches can be easily rebased without
    affecting other people.  But once it is published, you would
    not want to rewind it.

(2) ... if a topic branch has been fully merged to "master".
    Then you can delete it.  More importantly, you should not
    build on top of it -- other people may already want to
    change things related to the topic as patches against your
    "master", so if you need further changes, it is better to
    fork the topic (perhaps with the same name) afresh from the
    tip of "master".

Let's look at this example:

		   o---o---o---o---o---o---o---o---o---o "next"
		  /       /           /           /
		 /   a---a---b A     /           /
		/   /               /           /
	       /   /   c---c---c---c B         /
	      /   /   /             \         /
	     /   /   /   b---b C     \       /
	    /   /   /   /             \     /
    ---o---o---o---o---o---o---o---o---o---o---o "master"


A, B and C are topic branches.

 * A has one fix since it was merged up to "next".

 * B has finished.  It has been fully merged up to "master" and "next",
   and is ready to be deleted.

 * C has not merged to "next" at all.

We would want to allow C to be rebased, refuse A, and encourage
B to be deleted.

To compute (1):

	git rev-list ^master ^topic next
	git rev-list ^master        next

	if these match, topic has not merged in next at all.

To compute (2):

	git rev-list master..topic

	if this is empty, it is fully merged to "master".

DOC_END

```

----------------------------------------

# Файл: .\.git\hooks\pre-receive.sample

```
#!/bin/sh
#
# An example hook script to make use of push options.
# The example simply echoes all push options that start with 'echoback='
# and rejects all pushes when the "reject" push option is used.
#
# To enable this hook, rename this file to "pre-receive".

if test -n "$GIT_PUSH_OPTION_COUNT"
then
	i=0
	while test "$i" -lt "$GIT_PUSH_OPTION_COUNT"
	do
		eval "value=\$GIT_PUSH_OPTION_$i"
		case "$value" in
		echoback=*)
			echo "echo from the pre-receive-hook: ${value#*=}" >&2
			;;
		reject)
			exit 1
		esac
		i=$((i + 1))
	done
fi

```

----------------------------------------

# Файл: .\.git\hooks\prepare-commit-msg.sample

```
#!/bin/sh
#
# An example hook script to prepare the commit log message.
# Called by "git commit" with the name of the file that has the
# commit message, followed by the description of the commit
# message's source.  The hook's purpose is to edit the commit
# message file.  If the hook fails with a non-zero status,
# the commit is aborted.
#
# To enable this hook, rename this file to "prepare-commit-msg".

# This hook includes three examples. The first one removes the
# "# Please enter the commit message..." help message.
#
# The second includes the output of "git diff --name-status -r"
# into the message, just before the "git status" output.  It is
# commented because it doesn't cope with --amend or with squashed
# commits.
#
# The third example adds a Signed-off-by line to the message, that can
# still be edited.  This is rarely a good idea.

COMMIT_MSG_FILE=$1
COMMIT_SOURCE=$2
SHA1=$3

/usr/bin/perl -i.bak -ne 'print unless(m/^. Please enter the commit message/..m/^#$/)' "$COMMIT_MSG_FILE"

# case "$COMMIT_SOURCE,$SHA1" in
#  ,|template,)
#    /usr/bin/perl -i.bak -pe '
#       print "\n" . `git diff --cached --name-status -r`
# 	 if /^#/ && $first++ == 0' "$COMMIT_MSG_FILE" ;;
#  *) ;;
# esac

# SOB=$(git var GIT_COMMITTER_IDENT | sed -n 's/^\(.*>\).*$/Signed-off-by: \1/p')
# git interpret-trailers --in-place --trailer "$SOB" "$COMMIT_MSG_FILE"
# if test -z "$COMMIT_SOURCE"
# then
#   /usr/bin/perl -i.bak -pe 'print "\n" if !$first_line++' "$COMMIT_MSG_FILE"
# fi

```

----------------------------------------

# Файл: .\.git\hooks\push-to-checkout.sample

```
#!/bin/sh

# An example hook script to update a checked-out tree on a git push.
#
# This hook is invoked by git-receive-pack(1) when it reacts to git
# push and updates reference(s) in its repository, and when the push
# tries to update the branch that is currently checked out and the
# receive.denyCurrentBranch configuration variable is set to
# updateInstead.
#
# By default, such a push is refused if the working tree and the index
# of the remote repository has any difference from the currently
# checked out commit; when both the working tree and the index match
# the current commit, they are updated to match the newly pushed tip
# of the branch. This hook is to be used to override the default
# behaviour; however the code below reimplements the default behaviour
# as a starting point for convenient modification.
#
# The hook receives the commit with which the tip of the current
# branch is going to be updated:
commit=$1

# It can exit with a non-zero status to refuse the push (when it does
# so, it must not modify the index or the working tree).
die () {
	echo >&2 "$*"
	exit 1
}

# Or it can make any necessary changes to the working tree and to the
# index to bring them to the desired state when the tip of the current
# branch is updated to the new commit, and exit with a zero status.
#
# For example, the hook can simply run git read-tree -u -m HEAD "$1"
# in order to emulate git fetch that is run in the reverse direction
# with git push, as the two-tree form of git read-tree -u -m is
# essentially the same as git switch or git checkout that switches
# branches while keeping the local changes in the working tree that do
# not interfere with the difference between the branches.

# The below is a more-or-less exact translation to shell of the C code
# for the default behaviour for git's push-to-checkout hook defined in
# the push_to_deploy() function in builtin/receive-pack.c.
#
# Note that the hook will be executed from the repository directory,
# not from the working tree, so if you want to perform operations on
# the working tree, you will have to adapt your code accordingly, e.g.
# by adding "cd .." or using relative paths.

if ! git update-index -q --ignore-submodules --refresh
then
	die "Up-to-date check failed"
fi

if ! git diff-files --quiet --ignore-submodules --
then
	die "Working directory has unstaged changes"
fi

# This is a rough translation of:
#
#   head_has_history() ? "HEAD" : EMPTY_TREE_SHA1_HEX
if git cat-file -e HEAD 2>/dev/null
then
	head=HEAD
else
	head=$(git hash-object -t tree --stdin </dev/null)
fi

if ! git diff-index --quiet --cached --ignore-submodules $head --
then
	die "Working directory has staged changes"
fi

if ! git read-tree -u -m "$commit"
then
	die "Could not update working tree to new HEAD"
fi

```

----------------------------------------

# Файл: .\.git\hooks\sendemail-validate.sample

```
#!/bin/sh

# An example hook script to validate a patch (and/or patch series) before
# sending it via email.
#
# The hook should exit with non-zero status after issuing an appropriate
# message if it wants to prevent the email(s) from being sent.
#
# To enable this hook, rename this file to "sendemail-validate".
#
# By default, it will only check that the patch(es) can be applied on top of
# the default upstream branch without conflicts in a secondary worktree. After
# validation (successful or not) of the last patch of a series, the worktree
# will be deleted.
#
# The following config variables can be set to change the default remote and
# remote ref that are used to apply the patches against:
#
#   sendemail.validateRemote (default: origin)
#   sendemail.validateRemoteRef (default: HEAD)
#
# Replace the TODO placeholders with appropriate checks according to your
# needs.

validate_cover_letter () {
	file="$1"
	# TODO: Replace with appropriate checks (e.g. spell checking).
	true
}

validate_patch () {
	file="$1"
	# Ensure that the patch applies without conflicts.
	git am -3 "$file" || return
	# TODO: Replace with appropriate checks for this patch
	# (e.g. checkpatch.pl).
	true
}

validate_series () {
	# TODO: Replace with appropriate checks for the whole series
	# (e.g. quick build, coding style checks, etc.).
	true
}

# main -------------------------------------------------------------------------

if test "$GIT_SENDEMAIL_FILE_COUNTER" = 1
then
	remote=$(git config --default origin --get sendemail.validateRemote) &&
	ref=$(git config --default HEAD --get sendemail.validateRemoteRef) &&
	worktree=$(mktemp --tmpdir -d sendemail-validate.XXXXXXX) &&
	git worktree add -fd --checkout "$worktree" "refs/remotes/$remote/$ref" &&
	git config --replace-all sendemail.validateWorktree "$worktree"
else
	worktree=$(git config --get sendemail.validateWorktree)
fi || {
	echo "sendemail-validate: error: failed to prepare worktree" >&2
	exit 1
}

unset GIT_DIR GIT_WORK_TREE
cd "$worktree" &&

if grep -q "^diff --git " "$1"
then
	validate_patch "$1"
else
	validate_cover_letter "$1"
fi &&

if test "$GIT_SENDEMAIL_FILE_COUNTER" = "$GIT_SENDEMAIL_FILE_TOTAL"
then
	git config --unset-all sendemail.validateWorktree &&
	trap 'git worktree remove -ff "$worktree"' EXIT &&
	validate_series
fi

```

----------------------------------------

# Файл: .\.git\hooks\update.sample

```
#!/bin/sh
#
# An example hook script to block unannotated tags from entering.
# Called by "git receive-pack" with arguments: refname sha1-old sha1-new
#
# To enable this hook, rename this file to "update".
#
# Config
# ------
# hooks.allowunannotated
#   This boolean sets whether unannotated tags will be allowed into the
#   repository.  By default they won't be.
# hooks.allowdeletetag
#   This boolean sets whether deleting tags will be allowed in the
#   repository.  By default they won't be.
# hooks.allowmodifytag
#   This boolean sets whether a tag may be modified after creation. By default
#   it won't be.
# hooks.allowdeletebranch
#   This boolean sets whether deleting branches will be allowed in the
#   repository.  By default they won't be.
# hooks.denycreatebranch
#   This boolean sets whether remotely creating branches will be denied
#   in the repository.  By default this is allowed.
#

# --- Command line
refname="$1"
oldrev="$2"
newrev="$3"

# --- Safety check
if [ -z "$GIT_DIR" ]; then
	echo "Don't run this script from the command line." >&2
	echo " (if you want, you could supply GIT_DIR then run" >&2
	echo "  $0 <ref> <oldrev> <newrev>)" >&2
	exit 1
fi

if [ -z "$refname" -o -z "$oldrev" -o -z "$newrev" ]; then
	echo "usage: $0 <ref> <oldrev> <newrev>" >&2
	exit 1
fi

# --- Config
allowunannotated=$(git config --type=bool hooks.allowunannotated)
allowdeletebranch=$(git config --type=bool hooks.allowdeletebranch)
denycreatebranch=$(git config --type=bool hooks.denycreatebranch)
allowdeletetag=$(git config --type=bool hooks.allowdeletetag)
allowmodifytag=$(git config --type=bool hooks.allowmodifytag)

# check for no description
projectdesc=$(sed -e '1q' "$GIT_DIR/description")
case "$projectdesc" in
"Unnamed repository"* | "")
	echo "*** Project description file hasn't been set" >&2
	exit 1
	;;
esac

# --- Check types
# if $newrev is 0000...0000, it's a commit to delete a ref.
zero=$(git hash-object --stdin </dev/null | tr '[0-9a-f]' '0')
if [ "$newrev" = "$zero" ]; then
	newrev_type=delete
else
	newrev_type=$(git cat-file -t $newrev)
fi

case "$refname","$newrev_type" in
	refs/tags/*,commit)
		# un-annotated tag
		short_refname=${refname##refs/tags/}
		if [ "$allowunannotated" != "true" ]; then
			echo "*** The un-annotated tag, $short_refname, is not allowed in this repository" >&2
			echo "*** Use 'git tag [ -a | -s ]' for tags you want to propagate." >&2
			exit 1
		fi
		;;
	refs/tags/*,delete)
		# delete tag
		if [ "$allowdeletetag" != "true" ]; then
			echo "*** Deleting a tag is not allowed in this repository" >&2
			exit 1
		fi
		;;
	refs/tags/*,tag)
		# annotated tag
		if [ "$allowmodifytag" != "true" ] && git rev-parse $refname > /dev/null 2>&1
		then
			echo "*** Tag '$refname' already exists." >&2
			echo "*** Modifying a tag is not allowed in this repository." >&2
			exit 1
		fi
		;;
	refs/heads/*,commit)
		# branch
		if [ "$oldrev" = "$zero" -a "$denycreatebranch" = "true" ]; then
			echo "*** Creating a branch is not allowed in this repository" >&2
			exit 1
		fi
		;;
	refs/heads/*,delete)
		# delete branch
		if [ "$allowdeletebranch" != "true" ]; then
			echo "*** Deleting a branch is not allowed in this repository" >&2
			exit 1
		fi
		;;
	refs/remotes/*,commit)
		# tracking branch
		;;
	refs/remotes/*,delete)
		# delete tracking branch
		if [ "$allowdeletebranch" != "true" ]; then
			echo "*** Deleting a tracking branch is not allowed in this repository" >&2
			exit 1
		fi
		;;
	*)
		# Anything else (is there anything else?)
		echo "*** Update hook: unknown type of update to ref $refname of type $newrev_type" >&2
		exit 1
		;;
esac

# --- Finished
exit 0

```

----------------------------------------

# Файл: .\.git\info\exclude

```
# git ls-files --others --exclude-from=.git/info/exclude
# Lines that start with '#' are comments.
# For a project mostly in C, the following would be a good set of
# exclude patterns (uncomment them if you want to use them):
# *.[oa]
# *~

```

----------------------------------------

# Файл: .\.git\logs\HEAD

```
0000000000000000000000000000000000000000 38bc8ff0c50ad87baa4ff9e039aad38a870ec62d l00fi <yura.kabantsov@gmail.com> 1776841879 +0300	clone: from https://github.com/l00fi/obsidian_rag.git
38bc8ff0c50ad87baa4ff9e039aad38a870ec62d 38bc8ff0c50ad87baa4ff9e039aad38a870ec62d l00fi <yura.kabantsov@gmail.com> 1776842837 +0300	checkout: moving from main to rag
38bc8ff0c50ad87baa4ff9e039aad38a870ec62d 759a0a59059215255235ad1361c42965686fccde l00fi <yura.kabantsov@gmail.com> 1776842869 +0300	commit: rag init

```

----------------------------------------

# Файл: .\.git\logs\refs\heads\main

```
0000000000000000000000000000000000000000 38bc8ff0c50ad87baa4ff9e039aad38a870ec62d l00fi <yura.kabantsov@gmail.com> 1776841879 +0300	clone: from https://github.com/l00fi/obsidian_rag.git

```

----------------------------------------

# Файл: .\.git\logs\refs\heads\rag

```
0000000000000000000000000000000000000000 38bc8ff0c50ad87baa4ff9e039aad38a870ec62d l00fi <yura.kabantsov@gmail.com> 1776842831 +0300	branch: Created from main
38bc8ff0c50ad87baa4ff9e039aad38a870ec62d 759a0a59059215255235ad1361c42965686fccde l00fi <yura.kabantsov@gmail.com> 1776842869 +0300	commit: rag init

```

----------------------------------------

# Файл: .\.git\logs\refs\remotes\origin\HEAD

```
0000000000000000000000000000000000000000 38bc8ff0c50ad87baa4ff9e039aad38a870ec62d l00fi <yura.kabantsov@gmail.com> 1776841879 +0300	clone: from https://github.com/l00fi/obsidian_rag.git

```

----------------------------------------

# Файл: .\.git\logs\refs\remotes\origin\rag

```
0000000000000000000000000000000000000000 759a0a59059215255235ad1361c42965686fccde l00fi <yura.kabantsov@gmail.com> 1776842929 +0300	update by push

```

----------------------------------------

# Файл: .\.git\objects\56\0418d0ba5c3de9c6d94a2ac70ec5ca06ea1831

```
xXMSͺ+{&̊1LL`pRTKՒ,Ɋ{NSJ6qʫlA%9>uKl2{{׹jzASݹ5=j]H^h8 ~:3hjiV*7o_nz"v_Ԕ`U[=t:ajI>Ϩ5ҋµϻ:e;YzM՘݌ڊ]oSGx]jI'Nob:Z]Y1tG""ۇ~@ŽJO y{<S;=7ί-Z
|4h%_Xƾ)}	(`9ޏ;"1czβg*h>խD"g]SO"':䊴v	lċ)
AN"Wo:^vvi8.Pca-UgZ͏W**-28ܣynXl0B)e`jVlMԓ	СCSl=@Kv]IUO
@-[ў3ܑp)t_Oҋp[7B7ԞkW`_(8P_XQc&[Vx#y}$$Mp
AGX/\
Bg{"/ 6Uj$H
e'e#JKǱnF'>Isx ?pf!p#CP^t.?Cnk ֞N&C!\&Upecev WqЍZplGw;\R f`!
pѤsmfSā*&Sر)^TfD?LP	2+?a#&+Rze
l&zn5vm	n8a̗Fےֆn=ٷՋF b"[ib2(AJ<(oT*m7x
U+u鄞XpIvkr{ҕg:R6WNJ2(qQMQ3IXo#Mߛq4zQG̣RO=9ykh,5u\
S6/5Q6궻SSS#n2Woa)vZ~%n!-V5nXAXh5]<nFsRh$yPX-
~#Ig3H¹yB^Wˎv<qOgGL?+=jZ<-U- jA!}VX}K576J8cm~qĸ
hmtgȽqw
uDIjn%<L3 ,ۮ$ݸ/]kW}mުF8m.ưGs7ROE DVŅ5ukrS.TƆ2Y͟Alzr:ډf˹=Y|o$A#u#F+np6uUoj?i$[(5"AK//,8t
ȹ'JDD쫡+ΕVV-(I*M-w\p(BK'J2P|fy)/hEߓڲ"j>K}#ɖb`aD,9$dBI>
bޙ	)HB6K
9
3Jb
r54p3qt @a;PL0!+Xse`tљG`8=+;a9 `ͤ=	okAI@G2B08hFPFB2pL\,P4=r*Sc¤AB.Rf>*"]K5/0lWS9zfҴC/wf_k֍x~)wzxEA
-Ź}RDNxb" =	CumQɰh6xDѷĜDPD`G
HC9Y1j[`DQGG1}F㸅rbXۜw)ld`J%%H\Q-"[f-r)+$!!冾*FaPH/b;6⡊k>?kĞg0r9"w;0bI.Υr9;%+{&\KL܀r*XEƾeo4r^xeF i֎IE9>2 Џ86$Q)
`khͯˤC9
o"݁6hٺ̐kR֪!ZlF_&|H"^A-~z1i %!_nJQWBhrl\ů y14$
pq[8C%
G|k=Gx"%׮q	
```

----------------------------------------

# Файл: .\.git\objects\75\9a0a59059215255235ad1361c42965686fccde

```
x[  4ˣ$x.( 5N2I24:L8g ):)E=dU&ŋ:oC	s4-#9!Zz"h yEƻ}nkRWwh5 ` A*VFg
```

----------------------------------------

# Файл: .\.git\objects\96\039985fa4a1e6490cb628ccb2f7e98e3b1fa17

```
x+)JMU025a040031QK+KH-Ie(+gj9
.=$3=/(z3[s^xhUˤU몗"qaWc7=J RKq闫MqJgf'g&U0z)Ν%_hK\'b6װv3*"
NBfeY!|Bz#CJ  {f
```

----------------------------------------

# Файл: .\.git\objects\pack\pack-46427ede8989ec39f935255404bbc7394a27e243.idx

```
tOc                                                                                                                                                                                                                                                                                                                                                                                                                                                                  	   	   	   	   	   	   	   	   	   	   	   	   	   
   
   
   
   
   
   
   
   
   
   
   
   
   
   
   
   
   
   
                                          
   
   
   
                                                                                                                                                                                                         LP2|`mn{J+\$ly
pOo3H:8
{O9ӊ-@vhh$ǥrSOF:yIlYo޺ϷJXQEV6$eqFM_!+et,oV7.*Rȹ0ЮrcІ`dM4ѴN*Tt쬔v*8X#|g_c#L T 7N`zA4@EvoWܳO<^C]oT0z^Ѿia	:}$ж,=߶SNNUƙ{H
̏P듲^"!*!sE%x9i
[lҍ]بǆwNϙO o4M{9<~P*ާUZs]7w{J4`2	j
z{;3,?v    *            
  x  g    /}  
  +6        
`  *b  
FB~މ95%T9J'Cap>ovi
```

----------------------------------------

# Файл: .\.git\objects\pack\pack-46427ede8989ec39f935255404bbc7394a27e243.pack

```
PACK      
xA! ;n)P(cJe%7xdtXRNy,X# k%X>1 j1yyw}޹mKbQ耢=A 0?MUM2x340031QK+KH-Ie(+gj9.=$3=/(z3[s^xhUˤU몗°w6qγO})w($$2<:/W,ɛk)BHON-M-/Nիa&S݉;
.+KЖ 5,?OMmafgUD$.Hg'3L9˲B-~ZGN FfvExS]o0}W ej*RE'a$Ub`c~jԩysϹ>7(aNxey)+m܄uY1BFr̛E6-7ݨB8>ԓM8cz|S|M#'.NT
n0%lbnwYiP
YYk8eW_w1\mT場g<J'Ӧ|P9Q|ã,d|dҭC7J2AE_O݋	";q~+\m],#|a<ܳZ,1iG:a<B#'+B?Zy1u<_4|NnV400N4f9=!Ykey82xG
qѕAhhޣőw"dۓ3^ͳ8=RtQժڐVrn*?dYW
A[ŋ YC+%u`a	S +b"C;s-ޕ}6̒yBCZV+;_xUp^xK+㊏/LNLHr f!ºxXn}W$/G{rib][S4ul3HO3-4 -P4<Uq|/K>Dʴ@<{}WM9k[jީ{%VfEEx/ޏQ?:it} :ŧQWTۨC;c?ͶZS-P.k,ũ"ލ:Yt'_!	C1)r_x{-O`_/+
}U]FK.M)>#4g,C>H7ٖa1ދ.!]t"&5u K|,$dhө.}ˢ\+.t@Wя  ӮЃFD|^
~]* 3=	4ِyOpx/a]}H2EǞ챘?E]2
: CݵYdl4JBcrYr76BN7 > |huҽ _%
;ӟn[ t܃A)qr@nF8>އRBo"t@,CxJLa8ND	ZN(t84H۠%oGdOt5x7BJf{M,Oږ#is)7BBSXe1![^6]?_l!y2ؗ`5!{@:A[mP\Hpsch8҇vqj<v|嚍pK]`SW	 (!*$4Zc9*&').ԫ.EX_nXB\op9	5-CR`!>"Ta|	{*mm&Be#rR9bߓ4DpJ)x_ԤP#/')E*eD>UCJ(/
eX):QUM#R>)RܓMƚe[Nm;
ݴBA(/-XMinqvzv^فyD'PP%qɖv9u}6s'JxSgK~>ᚊ=$BҢd/L幁WE#!+z 2u
j|Yn3ٮi؛n'ƾc>z2n+\S	\[=5`hΣ5,r&3:P6G333cNרUMS\5o\(Zh$)ijR[ZX6SЧG- I
K+ǅ
KgQ
ϵ-sHAw@{d٠V[ӎl'52-U1$ܗ(JoDevuzg<ժu1wZx|qub2/ZYZ/%UAf
^GcCp\Y.
~9Tfl$ltxFL#)8R=hFS6fm1(}biR]_V#{M49#DOEm~a~U<)*cLش1::ӒF6{[͏ǺoPm&N ^YQ۲ 6Oҗ!҇gV/nXzIB6V˭wf(u3GH'DfZPhf(VJBRP2Q~킩h&'0aNd#3I"0w92];Yg^!s1:&'+fTaf$"i,
TFDU=Ehr<h|RH2Y1J1elrIҠŇ춎9?86դur5,ϔ)H0MEY"kT
I\y?jR{?ANOM3!đ!B{)zwM0l23Y_W`3!ИnW= u}Aj"S w֚l6AX3Dz 倊bNu}P#	VVIǔH]%bF)\O#jNx{)
O;&HԡDܐdsjU+$Y !_1ILS,?e	<eˢCɸfhNIdPޡ4c%!<^nROŇAXysNWBAo9vT1a諾+^vO_I逻!<_H2P?zkgzlҁ!i9hlAt.5kjkAltF(_dHw
5^TqY01
77xud.9VSC?>O12WT^!4
]ɴ8^&QP+2R
BVa13>CX?`znln7 @[5ՕƳj0[x31 r-/W'+0,W0_Ǘ W d	mx31 bb9z{boXx[k x340031QHO6+(aH}yo	zՋioO71taۂ=6 x-Ar0E9Pr:rab
 a)}XJ%H'yne&E9!$-LImteɟ9&ov';YNODsig?{s2WK>_Ȍ蛍2T"o
~BZ7c/t7=/i dU¹xAn0}> hshic+%Ʌ]ΐ~C7Ґ{I[i4Ri-<b?I#:*iGxf8cVЗGkàri ^7?2}$ir*έDVoqi"?h #G\dxn0h.[Tvd94d)ǟmi!ii7?8+CSs@b w bknQ@H*6)\I
EWh.\}(Lpe	$4'iIf$ayU 2X?{+ۅ7W9BN6\8wpCa7;jj[iM	#܅WH|$i'3ԓ8"X%+ITĸ$ʑYCSY1	c[S 7NgB>#lek3j<Z)#w:#x9~6,gXN	_h6y<O|f8-~83M>Hr$.|\ՎE
?"(Ǟ1q¼E;КM?[xMg&Qڠ^w
u`cލ0 (	L4-D YEhZkpoy^	]i1pAٽv7{'W?Vv!<S_9bGb)~J5Rʥ2.GqED5[1.դ"ש\k&z,flfaPY=uut.$${D4%>OZ  ĢQas@Toҁ㬪KKN#bwKY˦{DVnjʬU"֔SZ	VG/0Ҟ)Tuu|O']O ӯ?/ ox340031Qwssu
wtqMapZ]Ϝ?6u~; gxW]oG}KƶVyj&P*ewK]O( PQ~/}lٿ_s:	d>9ssb_|)CqdͶ ^T41PoTmeTWuTmOè'hu}
v+{Wd0{,Mǆ+)&.q :T)U"0`3F[dR*=+΍9*kl|tR,ԯUX'xԁU^Ah4[A,}w3#q턎0w|ohw(W(7X0dCRDIhNLk^\m8LխKwx~&:1LazIa#.C  f y>:~Bub^4*$vL-	V CdR}xӠ+u:Ey$rT
U+wb 6lSЇ` 勴:l[b|x$p)ӥ~s?TwmgLh0%0zǌ_W{ήaϵ֥Ф޼p\Y5l.Z
d#Y;Yq`vZF#pjC*u,!D=8_ /t3Gaf
CBa|Ç~Du]55Y&lFNL^RsW';WȫNq
[Zwz,`lW<Sf XJeDÁ?tQʑ}M
?/{v::}cvuw6]:]2	=+&ǙRNxew91$Ff4g7;MiO{p#=iqN;RAf!7:Oa @KrUQQyK=I4<wr[܌n8<S84u507+WyVo$2Ӕ_U7N<#źp=6\饩ok֥/r3؀#(C8W\Ib\9q&8g$Pk3jO枴ZLɫq:!ݝ؁߮7uJj=p{0s/s+es΃|z0LFyG"j9Xv(7\q*OV=_Q{5&6nPإ
 `juL1iKkZ+lC=Ref.]<Ѻ&Ӡ~yHI9A(j.7{,j=hd\AW`GKjEz}]':E.T[N\Slt,$T82ꠒ56
HhyCV=-XU32`䧦{ =~c·\hY(l]|W}Ȧ8v;#o)|^[B5y<AȋG>
Sc'|ѱPwG	5W<tS<+-56'x `2\Խ5QŌ4j?_	vHi';3
?-S*te$}x[DʀTh[DEY&_&X
Y\7Gn`IV
gǠiZgg"|'9՞PaEe<]@:gFdR+Vj2lM~ҩ8q61يHDحWN8XY!۶ßuu'`[i0RD,V*}m7x340031QHI/,HK+d8bjF5_r?oWeP\UǠçsk-zjKO-.OO."_/Q2s'TeQbz|IjEI|AQ~rjqq~H&3n{]w64fT0RWkEqoٞ /a	xks6~UܵӜ:R+'e<F,&I7@zI3.tɳ8pvb=7Yp}|81tI  ;!vƭ`.Gd o4nWU^} A^dK$+q\{c# ([qJ#0Q,Ic9F	5v:t<?x@|,x6$	IoO|| n39_ßG:5}?Gqz0ep6zqz>
&3
ZG+?9I
J}omXu%FE06@Qh1/.flbв Prd]+)k6d%?lx<]L;
^/lA'o,1%QWt1Z`Vnva\)r1/YƔ٭qr6-p:6vw&LئX !Om4`YtbL;4>nGgLb1_^η!]V^QXO//&V,\<SB霁_ONN/sJV#Xy;*iXSS>r	  <}g I̿&NYvHPzE	?3&y> #L'{O"r,wg(0K5ve@`~ncvUb4P"$G?]TWq$!#AOx ~CBAЇ%ʉ3iFYF
Tb~d")Q'.=Aꬉ#4FU<cRG4!bTDcR 
cyeBX4$| 1'<t6.Fp1|6ؙ^,o:6Ρ\\׭TF-Fzr>OJt4{eA{2}&qVK06˱)_!Bhق"!qMC[^Ibr1uhyD-MU+:z2qЋQa}~
:XecY<|_"UE)ۥsIjm$U_ji}D ::8~gTF7)mjuPv8|ksМPGl<&aAڭt1^:)]-KRF("pE jFVqɪBUY!-?ᜃqx,;Y`֦6$"D8%nyX▧%^߄I@ѫ/-5oMδG2:0cCIuإheD8W[)73TaOAȕJ[]({KFY+a֋5۳tz뮪_1DK/VE)= yL^!rQajX򶈉I}_M?'E$HRo40%r+Mq(tnno<;[	Ǡ}Z>>fq-]C@dcpdHpQ*.1Y2=I8.۾W,BN؄suF1XK}4QG;Ѷ:eU|6%(MbGX>TEO-KXWU2X3"`ro<s!XeF Oq*{˿Ԙj^*EZ;wUϽlJ-)uu|dYƬbQL<2¤`@Rr@rIO2	j&k%Kf$|S1ga2fLN e$V0n(>ZC

A9W?%
hC_#/dބY/`c߸j];ȃ}!,$,"i\}?ɇ˞VOG?80?P
dC/p}ӧ/QIc}p8yc*7-$sB{|<aS, #0EMќ^|^ж' rW*^V)7#+WW5oAR!k..uY$NB9b;.z&SO}h<j6/U#iţ&Y1(1>F},`b:H]kVf:1߉uW$
{Ơ|8jLb:j㎢~4yHfvZ(P~s/*}JbthW+05¥=ʊ
J	zh2i㠌:M
ͯhH[ ix?͒r` QJ܉k؏Ӽ$CɪٹFmcç_fN4 f\[&eH[2l\URdv{
Ͽze UIuQw{
}­Fߐ
pgc>ƾsjEg}3qq@ceJ<5F\?@ly}bR*76r~t75wGL`cfޚөumլY50PR@#PǂYU{	JMC`a 9w[C2LrL-j\Z8߉9 xdHxMBa)	4[
*O#H5\j95}.1w
 UihyBw[AyJzKExa Jw
z/hP>izvg$w?+"TpenE/&&zNY- -7oQ7#
$x"̗@Q|֖Y)nNq;җ/Zrk5-sL$L.V [1q79kA^_tm6؈@bqTS8%x:zYBAtnnV$mR"CE%eY:Iu8T1+m"NSxvE
:E}D^ZkKY
7EgJSr\;X~0Xo\z=	mM@JFߪ./te9.xk^5deHا:gã}7Ե 4a=N'W6m/S
,AM^_@ݨոZn+hg~%؇'_C_y`o(g==Ț(;_ەp)l++G5 I)Ij걏>	k]7wPJ/tNܖNEgF?Gnӵ}-;ns`VOdݘvvAݞͶ>;+Yjn4gc"(3{][Rj9em[=\C
555JWFH=-ݶڻtqK|JYJZ1ڽ(ks?8ߕ?z&3yd!q3C|F.ZNjm[lѤdZ
Φ$&ZQKmd1{XvPqSl}`1=P.*xg{lWs}So=ɷm\@1,X2}H U@cp5֋=I4u܂߆w;AonF?~GFI5.טi}0IĶ\l[#5wxae2̮R>z׍akm
Ue\.ک{u΁`8{Aqfg(!fgaGRy|jiR2xVor$i7An}.,Z^*.xRPP̋OOIK/PR02'VX*94/;8*$l,_ZX 7%esr #ļx]Kn0D<UH 'h2eԷ/or933!~t6ʂZWT{oZ!6S<qÅcn&9Fqju.?&rvƆ~yO4ZEkէކaa]
 {> %.WhBE@tDDN~k"xV[o6~ 0Gv&hÐXi]w3,*$3wx)aos>^ضB
}0MjD	6#O
j2|ieyqsO(UǳS.H⛫+vwwG#x$cm꫄ a~zJ=R;^09-P&b*&g).E_USmA^0 *a$7hQw0Ah\I	]ڬ.DHHrx5Y1
*iЛhnQ9OWiV+R~)T6+BV )aάvհU\3AȎW,a%.St:#3upjUk`YY۫u}`kVJ+f,>WCS]I`RL'4

=M9pT6·\boN_ҺQA_(g9^ؖF%V힦T(SS
Tٵj=RoG`eL+ܭ#&^8ÉC gz~XfϕgIc@41Mk6G_tέ׊4Bv(jp?'O? ̆0([%`?Sb_͇i	J0dZdؚVt.Րj2Zq+aK'ܶzQx́Wgc8y|22M=6w|Y_;YmHa_7qۨ ep
 5w;)ʛm-_x[)ZO
/v(^$B&{*xꨋ6n%ˈ&L#Žl<>/qz1}ajs և$Ze
lû6}GQD'|LT&)Z4zA?i!4 mdu򃉬A d[)(CN	lrϭ#և' sxAx
ʱ
0)^g
?JPc$O5U,odSU[䄳)8
&FB~މ95%T9J'C
```

----------------------------------------

# Файл: .\.git\objects\pack\pack-46427ede8989ec39f935255404bbc7394a27e243.rev

```
RIDX                     
                           	                
FB~މ95%T9J'C$<aOJ:4Γ̷lu 
```

----------------------------------------

# Файл: .\.git\refs\heads\main

```
38bc8ff0c50ad87baa4ff9e039aad38a870ec62d

```

----------------------------------------

# Файл: .\.git\refs\heads\rag

```
759a0a59059215255235ad1361c42965686fccde

```

----------------------------------------

# Файл: .\.git\refs\remotes\origin\HEAD

```
ref: refs/remotes/origin/main

```

----------------------------------------

# Файл: .\.git\refs\remotes\origin\rag

```
759a0a59059215255235ad1361c42965686fccde

```

----------------------------------------

# Файл: .\data\raw\docs\doc1.txt

```
Hadoop and Hive are foundational technologies for large scale batch analytics.
Spark extends this with in-memory execution and a Python API called PySpark.
For RAG pipelines, batch ETL prepares chunks and metadata before vector indexing.

```

----------------------------------------

# Файл: .\data\raw\docs\doc2.txt

```
Industrial RAG requires document versioning, lineage, and repeatable ingestion jobs.
Hive tables help track structured metadata while object storage keeps raw files.
A lightweight laptop setup can simulate this architecture using Docker containers.

```

----------------------------------------

# Файл: .\docs\ML_ENGINEER_GUIDE.md

```
# ML Engineer Guide

Этот документ описывает, как использовать стенд для развития RAG-модели, не ломая DE-часть.

## 1) Что уже сделано DE-командой

- Инкрементальный ingestion и idempotency.
- DQ + quarantine.
- Manifest и registry (upsert/delete semantics).
- Audit/metrics/checkpoints для наблюдаемости.
- Подготовка `silver` слоя с чанками и запись в Qdrant.

ML-инженеру не нужно переписывать это: ваша зона в основном `jobs/rag_text_processor.py`.

## 2) Где вносить ML-изменения

Рабочая точка:

- `jobs/rag_text_processor.py`

Главные функции:

- `chunk_text()` — стратегия разбиения текста.
- `deterministic_vector()` — текущий placeholder embedding.
- `upsert_chunks_to_qdrant()` — payload для векторной БД.

## 3) Как заменить placeholder embedding на модель

Текущая реализация `deterministic_vector()` нужна для дешёвых smoke-тестов.

Рекомендуемый путь:

1. Заменить `deterministic_vector()` на вызов локального/удалённого embedding сервиса.
2. Оставить контракт длины вектора через `VECTOR_SIZE` в `.env`.
3. Обновить payload в `upsert_chunks_to_qdrant()` только при необходимости (например, добавить `model_name`, `embedding_version`).

## 4) Какие параметры настраивать через `.env`

Ключевые для ML/RAG:

- `chunk_size` (в `jobs/de_policy_config.json`)
- `chunk_overlap` (в `jobs/de_policy_config.json`)
- `VECTOR_SIZE`
- `QDRANT_COLLECTION`
- `qdrant_retries` (в `jobs/de_policy_config.json`)

Также можно менять:

- `RAW_DOCS_GLOB` (источник документов)
- все HDFS пути для переезда по слоям

## 5) Рекомендуемый рабочий цикл для экспериментов

1. Подготовить/изменить документы в `data/raw/docs`.
2. Подкрутить `CHUNK_SIZE`/`CHUNK_OVERLAP` в `.env`.
3. Запустить ingestion:
   - `docker exec -it spark bash -lc "/opt/spark/bin/spark-submit /opt/spark/jobs/ingest_docs.py"`
4. Проверить DE-метрики:
   - `pipeline_run_audit`
   - `pipeline_dq_metrics`
5. Проверить retrieval-качество на своей тестовой выборке.

## 6) Правила безопасных изменений

- Не меняйте schema/paths без необходимости: это влияет на DE-слой.
- Не удаляйте `doc_id`, `doc_signature`, `chunk_id` — это ключи консистентности.
- Если меняете embedding-модель, фиксируйте `embedding_version` в payload.
- Если меняете стратегию chunking, делайте reindex в новую коллекцию (`QDRANT_COLLECTION`), затем переключайте потребителя.

## 7) Что измерять как ML-инженеру

Минимум:

- retrieval hit@k / recall@k на эталонных запросах,
- latency embedding и upsert,
- размер индекса и рост по данным,
- влияние chunking-параметров на качество.

## 8) Что дальше улучшать

- Добавить reranker (например, cross-encoder).
- Версионировать коллекции (`rag_chunks_v1`, `rag_chunks_v2`) и делать alias switch.
- Добавить offline evaluation harness на фиксированном наборе Q/A.

```

----------------------------------------

# Файл: .\jobs\de_pipeline.py

```
import json
import os
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

from rag_text_processor import (
    chunk_text,
    delete_doc_ids_from_qdrant,
    ensure_collection,
    upsert_chunks_to_qdrant,
)


RAW_DOCS_GLOB = os.getenv("RAW_DOCS_GLOB", "/opt/spark/data/raw/docs/*.txt")
SPARK_APP_NAME = os.getenv("SPARK_APP_NAME", "rag-doc-ingestion")
SPARK_WAREHOUSE_DIR = os.getenv("SPARK_WAREHOUSE_DIR", "hdfs://namenode:9000/user/hive/warehouse")
SPARK_DEFAULT_FS = os.getenv("SPARK_DEFAULT_FS", "hdfs://namenode:9000")
HIVE_METASTORE_URIS = os.getenv("HIVE_METASTORE_URIS", "thrift://hive-metastore:9083")

HDFS_BRONZE_PATH = os.getenv("HDFS_BRONZE_PATH", "hdfs://namenode:9000/rag/bronze/docs")
HDFS_BRONZE_QUARANTINE_PATH = os.getenv(
    "HDFS_BRONZE_QUARANTINE_PATH",
    "hdfs://namenode:9000/rag/bronze/quarantine",
)
HDFS_SILVER_PATH = os.getenv("HDFS_SILVER_PATH", "hdfs://namenode:9000/rag/silver/chunks")
HDFS_MANIFEST_PATH = os.getenv("HDFS_MANIFEST_PATH", "hdfs://namenode:9000/rag/system/manifest")
HDFS_DOC_REGISTRY_PATH = os.getenv("HDFS_DOC_REGISTRY_PATH", "hdfs://namenode:9000/rag/system/doc_registry")
HDFS_RUN_AUDIT_PATH = os.getenv("HDFS_RUN_AUDIT_PATH", "hdfs://namenode:9000/rag/system/run_audit")
HDFS_RUN_STEPS_PATH = os.getenv("HDFS_RUN_STEPS_PATH", "hdfs://namenode:9000/rag/system/run_steps")
HDFS_DQ_PATH = os.getenv("HDFS_DQ_PATH", "hdfs://namenode:9000/rag/system/dq_metrics")
HDFS_CHECKPOINT_PATH = os.getenv("HDFS_CHECKPOINT_PATH", "hdfs://namenode:9000/rag/system/checkpoints")

DE_POLICY_CONFIG_PATH = os.getenv("DE_POLICY_CONFIG_PATH", "/opt/spark/jobs/de_policy_config.json")

DEFAULT_DE_POLICY = {
    "chunk_size": 220,
    "chunk_overlap": 40,
    "min_doc_length": 20,
    "max_doc_length": 20000,
    "qdrant_retries": 2,
}


def load_de_policy():
    policy = dict(DEFAULT_DE_POLICY)
    try:
        with open(DE_POLICY_CONFIG_PATH, "r", encoding="utf-8") as file:
            file_policy = json.load(file)
        policy.update(file_policy)
    except FileNotFoundError:
        pass
    return {
        "chunk_size": int(policy["chunk_size"]),
        "chunk_overlap": int(policy["chunk_overlap"]),
        "min_doc_length": int(policy["min_doc_length"]),
        "max_doc_length": int(policy["max_doc_length"]),
        "qdrant_retries": int(policy["qdrant_retries"]),
    }


def bootstrap_hive_tables(spark):
    spark.sql("CREATE DATABASE IF NOT EXISTS rag")

    spark.sql(
        f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS rag.bronze_docs (
            doc_text STRING,
            source_path STRING,
            doc_id STRING,
            doc_signature STRING,
            run_id STRING,
            ingested_at BIGINT
        )
        STORED AS PARQUET
        LOCATION '{HDFS_BRONZE_PATH}'
        """
    )

    spark.sql(
        f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS rag.bronze_quarantine_docs (
            source_path STRING,
            doc_text STRING,
            doc_id STRING,
            doc_signature STRING,
            reject_reason STRING,
            run_id STRING,
            ingested_at BIGINT
        )
        STORED AS PARQUET
        LOCATION '{HDFS_BRONZE_QUARANTINE_PATH}'
        """
    )

    spark.sql(
        f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS rag.silver_chunks (
            doc_id STRING,
            source_path STRING,
            chunk_id STRING,
            chunk_text STRING,
            doc_signature STRING,
            run_id STRING,
            ingested_at BIGINT
        )
        STORED AS PARQUET
        LOCATION '{HDFS_SILVER_PATH}'
        """
    )

    spark.sql(
        f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS rag.processed_doc_manifest (
            doc_signature STRING,
            doc_id STRING,
            source_path STRING,
            processed_at BIGINT,
            run_id STRING
        )
        STORED AS PARQUET
        LOCATION '{HDFS_MANIFEST_PATH}'
        """
    )

    spark.sql(
        f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS rag.doc_registry (
            source_path STRING,
            doc_id STRING,
            doc_signature STRING,
            is_active BOOLEAN,
            event_type STRING,
            run_id STRING,
            changed_at BIGINT
        )
        STORED AS PARQUET
        LOCATION '{HDFS_DOC_REGISTRY_PATH}'
        """
    )

    spark.sql(
        f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS rag.pipeline_run_audit (
            run_id STRING,
            started_at BIGINT,
            finished_at BIGINT,
            status STRING,
            raw_docs_seen BIGINT,
            docs_after_dq BIGINT,
            new_docs BIGINT,
            chunks_loaded BIGINT,
            error_message STRING
        )
        STORED AS PARQUET
        LOCATION '{HDFS_RUN_AUDIT_PATH}'
        """
    )

    spark.sql(
        f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS rag.pipeline_run_steps (
            run_id STRING,
            step_name STRING,
            status STRING,
            started_at BIGINT,
            finished_at BIGINT,
            details STRING
        )
        STORED AS PARQUET
        LOCATION '{HDFS_RUN_STEPS_PATH}'
        """
    )

    spark.sql(
        f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS rag.pipeline_dq_metrics (
            run_id STRING,
            metric_name STRING,
            metric_value BIGINT,
            measured_at BIGINT
        )
        STORED AS PARQUET
        LOCATION '{HDFS_DQ_PATH}'
        """
    )

    spark.sql(
        f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS rag.pipeline_checkpoints (
            checkpoint_name STRING,
            checkpoint_value STRING,
            run_id STRING,
            updated_at BIGINT
        )
        STORED AS PARQUET
        LOCATION '{HDFS_CHECKPOINT_PATH}'
        """
    )


def build_spark():
    return (
        SparkSession.builder.appName(SPARK_APP_NAME)
        .config("spark.sql.warehouse.dir", SPARK_WAREHOUSE_DIR)
        .config("spark.hadoop.fs.defaultFS", SPARK_DEFAULT_FS)
        .config("hive.metastore.uris", HIVE_METASTORE_URIS)
        .enableHiveSupport()
        .getOrCreate()
    )


def write_run_audit(spark, payload: dict):
    schema = T.StructType(
        [
            T.StructField("run_id", T.StringType(), False),
            T.StructField("started_at", T.LongType(), False),
            T.StructField("finished_at", T.LongType(), False),
            T.StructField("status", T.StringType(), False),
            T.StructField("raw_docs_seen", T.LongType(), False),
            T.StructField("docs_after_dq", T.LongType(), False),
            T.StructField("new_docs", T.LongType(), False),
            T.StructField("chunks_loaded", T.LongType(), False),
            T.StructField("error_message", T.StringType(), True),
        ]
    )
    spark.createDataFrame([payload], schema=schema).write.mode("append").format("parquet").save(
        HDFS_RUN_AUDIT_PATH
    )


def write_run_step(spark, payload: dict):
    schema = T.StructType(
        [
            T.StructField("run_id", T.StringType(), False),
            T.StructField("step_name", T.StringType(), False),
            T.StructField("status", T.StringType(), False),
            T.StructField("started_at", T.LongType(), False),
            T.StructField("finished_at", T.LongType(), False),
            T.StructField("details", T.StringType(), True),
        ]
    )
    spark.createDataFrame([payload], schema=schema).write.mode("append").format("parquet").save(
        HDFS_RUN_STEPS_PATH
    )


def write_dq_metrics(spark, run_id: str, measured_at: int, metrics: dict):
    rows = [(run_id, name, int(value), measured_at) for name, value in metrics.items()]
    schema = T.StructType(
        [
            T.StructField("run_id", T.StringType(), False),
            T.StructField("metric_name", T.StringType(), False),
            T.StructField("metric_value", T.LongType(), False),
            T.StructField("measured_at", T.LongType(), False),
        ]
    )
    spark.createDataFrame(rows, schema=schema).write.mode("append").format("parquet").save(HDFS_DQ_PATH)


def write_checkpoint(spark, run_id: str, updated_at: int):
    schema = T.StructType(
        [
            T.StructField("checkpoint_name", T.StringType(), False),
            T.StructField("checkpoint_value", T.StringType(), False),
            T.StructField("run_id", T.StringType(), False),
            T.StructField("updated_at", T.LongType(), False),
        ]
    )
    spark.createDataFrame(
        [("last_successful_run_id", run_id, run_id, updated_at)],
        schema=schema,
    ).write.mode("append").format("parquet").save(HDFS_CHECKPOINT_PATH)


def run_step(spark, run_id: str, step_name: str, callable_fn):
    started = int(time.time())
    try:
        result = callable_fn()
        finished = int(time.time())
        write_run_step(
            spark,
            {
                "run_id": run_id,
                "step_name": step_name,
                "status": "success",
                "started_at": started,
                "finished_at": finished,
                "details": None,
            },
        )
        return result
    except Exception as exc:
        finished = int(time.time())
        write_run_step(
            spark,
            {
                "run_id": run_id,
                "step_name": step_name,
                "status": "failed",
                "started_at": started,
                "finished_at": finished,
                "details": str(exc)[:2000],
            },
        )
        raise


def run_with_retry(retries: int, callable_fn):
    attempts = retries + 1
    last_exc = None
    for attempt in range(1, attempts + 1):
        try:
            return callable_fn()
        except Exception as exc:
            last_exc = exc
            if attempt == attempts:
                raise
            time.sleep(1 + attempt)
    if last_exc:
        raise last_exc


def main():
    spark = build_spark()
    bootstrap_hive_tables(spark)
    de_policy = load_de_policy()

    started_at = int(time.time())
    run_id = f"run_{started_at}"
    ingestion_ts = started_at
    status = "success"
    error_message = None

    raw_docs_seen = 0
    docs_after_dq = 0
    new_docs = 0
    updated_docs = 0
    deleted_docs = 0
    quarantined_docs = 0
    chunks_loaded = 0

    try:
        raw_schema = T.StructType(
            [
                T.StructField("doc_text", T.StringType(), True),
                T.StructField("source_path", T.StringType(), True),
                T.StructField("doc_id", T.StringType(), True),
                T.StructField("doc_signature", T.StringType(), True),
                T.StructField("doc_length", T.IntegerType(), True),
                T.StructField("run_id", T.StringType(), True),
                T.StructField("ingested_at", T.LongType(), True),
            ]
        )

        def load_raw_documents():
            try:
                return (
                    spark.read.format("text")
                    .load(RAW_DOCS_GLOB)
                    .withColumnRenamed("value", "doc_text")
                    .withColumn("source_path", F.input_file_name())
                    .withColumn("doc_id", F.sha2(F.col("source_path"), 256))
                    .withColumn(
                        "doc_signature",
                        F.sha2(F.concat_ws("|", F.col("source_path"), F.col("doc_text")), 256),
                    )
                    .withColumn("doc_length", F.length(F.col("doc_text")))
                    .withColumn("run_id", F.lit(run_id))
                    .withColumn("ingested_at", F.lit(ingestion_ts))
                )
            except Exception:
                return spark.createDataFrame([], schema=raw_schema)

        raw_df = run_step(
            spark,
            run_id,
            "load_raw_documents",
            load_raw_documents,
        )

        raw_docs_seen = raw_df.count()

        dq_df = run_step(
            spark,
            run_id,
            "dq_filter",
            lambda: raw_df.where(
                (F.length(F.trim(F.col("doc_text"))) > 0)
                & (F.col("doc_length") >= F.lit(de_policy["min_doc_length"]))
                & (F.col("doc_length") <= F.lit(de_policy["max_doc_length"]))
            ),
        )
        docs_after_dq = dq_df.count()
        quarantined_docs = raw_docs_seen - docs_after_dq

        quarantine_df = raw_df.where(
            (F.length(F.trim(F.col("doc_text"))) == 0)
            | (F.col("doc_length") < F.lit(de_policy["min_doc_length"]))
            | (F.col("doc_length") > F.lit(de_policy["max_doc_length"]))
        ).withColumn(
            "reject_reason",
            F.when(F.length(F.trim(F.col("doc_text"))) == 0, F.lit("empty_text"))
            .when(F.col("doc_length") < F.lit(de_policy["min_doc_length"]), F.lit("too_short"))
            .otherwise(F.lit("too_long")),
        )
        if quarantined_docs > 0:
            quarantine_df.select(
                "source_path",
                "doc_text",
                "doc_id",
                "doc_signature",
                "reject_reason",
                "run_id",
                "ingested_at",
            ).write.mode("append").format("parquet").save(HDFS_BRONZE_QUARANTINE_PATH)

        active_registry_df = spark.table("rag.doc_registry")
        registry_window = Window.partitionBy("source_path").orderBy(F.col("changed_at").desc())
        latest_registry_df = (
            active_registry_df.withColumn("rn", F.row_number().over(registry_window))
            .where(F.col("rn") == 1)
            .drop("rn")
        )

        previous_active_df = latest_registry_df.where(F.col("is_active") == F.lit(True)).select(
            "source_path",
            F.col("doc_id").alias("prev_doc_id"),
            F.col("doc_signature").alias("prev_doc_signature"),
        )

        seen_signatures_df = spark.table("rag.processed_doc_manifest").select("doc_signature").distinct()
        new_docs_df = dq_df.join(seen_signatures_df, on="doc_signature", how="left_anti")
        new_docs = new_docs_df.count()

        changed_docs_df = dq_df.alias("curr").join(
            previous_active_df.alias("prev"),
            on="source_path",
            how="inner",
        ).where(F.col("curr.doc_signature") != F.col("prev.prev_doc_signature"))
        updated_docs = changed_docs_df.select("source_path").distinct().count()

        deleted_docs_df = previous_active_df.join(
            dq_df.select("source_path").distinct(),
            on="source_path",
            how="left_anti",
        )
        deleted_docs = deleted_docs_df.count()

        update_registry_df = dq_df.select(
            "source_path",
            "doc_id",
            "doc_signature",
            F.lit(True).alias("is_active"),
            F.lit("upsert").alias("event_type"),
            "run_id",
            F.lit(ingestion_ts).alias("changed_at"),
        )

        delete_registry_df = deleted_docs_df.select(
            "source_path",
            F.col("prev_doc_id").alias("doc_id"),
            F.col("prev_doc_signature").alias("doc_signature"),
            F.lit(False).alias("is_active"),
            F.lit("delete").alias("event_type"),
            F.lit(run_id).alias("run_id"),
            F.lit(ingestion_ts).alias("changed_at"),
        )

        registry_events_df = update_registry_df.unionByName(delete_registry_df)
        registry_events_df.write.mode("append").format("parquet").save(HDFS_DOC_REGISTRY_PATH)

        if new_docs > 0:
            new_docs_df.select(
                "doc_text",
                "source_path",
                "doc_id",
                "doc_signature",
                "run_id",
                "ingested_at",
            ).write.mode("append").format("parquet").save(HDFS_BRONZE_PATH)

            chunk_udf = F.udf(
                lambda x: chunk_text(
                    x,
                    de_policy["chunk_size"],
                    de_policy["chunk_overlap"],
                ),
                T.ArrayType(T.StringType()),
            )
            chunks_df = (
                new_docs_df.withColumn("chunks", chunk_udf(F.col("doc_text")))
                .withColumn("chunk_text", F.explode(F.col("chunks")))
                .withColumn(
                    "chunk_id",
                    F.sha2(
                        F.concat_ws("|", F.col("doc_signature"), F.col("chunk_text")),
                        256,
                    ),
                )
                .select(
                    "doc_id",
                    "source_path",
                    "chunk_id",
                    "chunk_text",
                    "doc_signature",
                    "run_id",
                    "ingested_at",
                )
            )

            chunks_loaded = chunks_df.count()
            chunks_df.write.mode("append").format("parquet").save(HDFS_SILVER_PATH)

            manifest_df = new_docs_df.select(
                "doc_signature",
                "doc_id",
                "source_path",
                F.lit(ingestion_ts).alias("processed_at"),
                "run_id",
            )
            manifest_df.write.mode("append").format("parquet").save(HDFS_MANIFEST_PATH)

            changed_doc_ids = [r["doc_id"] for r in changed_docs_df.select("doc_id").distinct().collect()]
            deleted_doc_ids = [r["prev_doc_id"] for r in deleted_docs_df.select("prev_doc_id").distinct().collect()]
            if changed_doc_ids or deleted_doc_ids:
                run_with_retry(
                    de_policy["qdrant_retries"],
                    lambda: delete_doc_ids_from_qdrant(changed_doc_ids + deleted_doc_ids),
                )

            rows = [r.asDict() for r in chunks_df.collect()]
            run_with_retry(de_policy["qdrant_retries"], ensure_collection)
            run_with_retry(de_policy["qdrant_retries"], lambda: upsert_chunks_to_qdrant(rows))
        elif deleted_docs > 0:
            deleted_doc_ids = [r["prev_doc_id"] for r in deleted_docs_df.select("prev_doc_id").distinct().collect()]
            run_with_retry(
                de_policy["qdrant_retries"],
                lambda: delete_doc_ids_from_qdrant(deleted_doc_ids),
            )

        write_dq_metrics(
            spark,
            run_id=run_id,
            measured_at=ingestion_ts,
            metrics={
                "raw_docs_seen": raw_docs_seen,
                "docs_after_dq": docs_after_dq,
                "quarantined_docs": quarantined_docs,
                "new_docs_detected": new_docs,
                "updated_docs_detected": updated_docs,
                "deleted_docs_detected": deleted_docs,
                "chunks_loaded": chunks_loaded,
            },
        )
        write_checkpoint(spark, run_id, int(time.time()))
    except Exception as exc:
        status = "failed"
        error_message = str(exc)[:2000]
        raise
    finally:
        finished_at = int(time.time())
        write_run_audit(
            spark,
            {
                "run_id": run_id,
                "started_at": started_at,
                "finished_at": finished_at,
                "status": status,
                "raw_docs_seen": raw_docs_seen,
                "docs_after_dq": docs_after_dq,
                "new_docs": new_docs,
                "chunks_loaded": chunks_loaded,
                "error_message": error_message,
            },
        )
        print(
            json.dumps(
                {
                    "status": status,
                    "run_id": run_id,
                    "raw_docs_seen": raw_docs_seen,
                    "docs_after_dq": docs_after_dq,
                    "new_docs": new_docs,
                    "updated_docs": updated_docs,
                    "deleted_docs": deleted_docs,
                    "quarantined_docs": quarantined_docs,
                    "chunks_loaded": chunks_loaded,
                },
                indent=2,
            )
        )
        spark.stop()


if __name__ == "__main__":
    main()

```

----------------------------------------

# Файл: .\jobs\de_policy_config.json

```
{
  "min_doc_length": 20,
  "max_doc_length": 20000,
  "chunk_size": 220,
  "chunk_overlap": 40,
  "qdrant_retries": 2
}

```

----------------------------------------

# Файл: .\jobs\ingest_docs.py

```
"""
Legacy-compatible ingestion entrypoint.

Keep this file as a stable command target for:
- docs and shell history
- orchestration configs
- external scripts that call `ingest_docs.py`
"""

from de_pipeline import main as run_de_pipeline


def main():
    run_de_pipeline()


if __name__ == "__main__":
    main()

```

----------------------------------------

# Файл: .\jobs\rag_text_processor.py

```
import hashlib
import json
import os
import urllib.error
import urllib.request


QDRANT_URL = os.getenv("QDRANT_URL", "http://qdrant:6333")
QDRANT_COLLECTION = os.getenv("QDRANT_COLLECTION", "rag_chunks")
VECTOR_SIZE = int(os.getenv("VECTOR_SIZE", "16"))


def deterministic_vector(text: str, dim: int = VECTOR_SIZE):
    digest = hashlib.sha256(text.encode("utf-8")).digest()
    values = []
    for i in range(dim):
        values.append(digest[i % len(digest)] / 255.0)
    return values


def chunk_text(text: str, chunk_size: int, overlap: int):
    text = (text or "").strip()
    if not text:
        return []

    chunks = []
    step = max(chunk_size - overlap, 1)
    for start in range(0, len(text), step):
        part = text[start : start + chunk_size]
        if part:
            chunks.append(part)
    return chunks


def ensure_collection():
    payload = {
        "vectors": {
            "size": VECTOR_SIZE,
            "distance": "Cosine",
        }
    }
    qdrant_put(
        f"/collections/{QDRANT_COLLECTION}",
        payload,
        timeout=15,
    )


def upsert_chunks_to_qdrant(chunk_rows):
    points = []
    for row in chunk_rows:
        chunk_id = row["chunk_id"]
        vector = deterministic_vector(row["chunk_text"])
        points.append(
            {
                "id": chunk_id,
                "vector": vector,
                "payload": {
                    "doc_id": row["doc_id"],
                    "source_path": row["source_path"],
                    "chunk_text": row["chunk_text"],
                    "ingested_at": row["ingested_at"],
                },
            }
        )

    if not points:
        return

    qdrant_put(
        f"/collections/{QDRANT_COLLECTION}/points?wait=true",
        {"points": points},
        timeout=30,
    )


def delete_doc_ids_from_qdrant(doc_ids):
    for doc_id in doc_ids:
        qdrant_post(
            f"/collections/{QDRANT_COLLECTION}/points/delete?wait=true",
            {
                "filter": {
                    "must": [
                        {
                            "key": "doc_id",
                            "match": {"value": doc_id},
                        }
                    ]
                }
            },
            timeout=30,
        )


def qdrant_put(path: str, payload: dict, timeout: int = 30):
    body = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        url=f"{QDRANT_URL}{path}",
        data=body,
        headers={"Content-Type": "application/json"},
        method="PUT",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as response:
            if response.status >= 400:
                raise RuntimeError(f"Qdrant request failed with status={response.status}")
    except urllib.error.HTTPError as exc:
        raise RuntimeError(f"Qdrant HTTP error: {exc.code} {exc.reason}") from exc
    except urllib.error.URLError as exc:
        raise RuntimeError(f"Qdrant URL error: {exc.reason}") from exc


def qdrant_post(path: str, payload: dict, timeout: int = 30):
    body = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        url=f"{QDRANT_URL}{path}",
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as response:
            if response.status >= 400:
                raise RuntimeError(f"Qdrant request failed with status={response.status}")
    except urllib.error.HTTPError as exc:
        raise RuntimeError(f"Qdrant HTTP error: {exc.code} {exc.reason}") from exc
    except urllib.error.URLError as exc:
        raise RuntimeError(f"Qdrant URL error: {exc.reason}") from exc

```

----------------------------------------

# Файл: .\jobs\requirements.txt

```
# No external Python dependencies are required for the demo job.

```

----------------------------------------

