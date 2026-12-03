#!/usr/bin/env python3
import argparse
import os
import sys

QUERY_NODES = {
    1: {"ARTICLE_SPLITTER", "YEAR_FILTER", "LANGUAGE_FILTER"},
    2: {"ARTICLE_SPLITTER", "YEAR_FILTER", "BIOGRAPHY_FILTER", "IMAGE_DOWNLOADER"},
    3: {"ARTICLE_SPLITTER", "TOKENIZER", "UNIQUE_WORDS_FILTER", "HASHER", "WORD_COUNTER"},
    4: {"ARTICLE_SPLITTER", "TOKENIZER", "UNIQUE_WORDS_FILTER", "HASHER", "WORD_COUNTER", "JOIN_TOP_20"},
    5: {"ARTICLE_SPLITTER", "TOKENIZER", "SUM_HASHER", "SUM", "SUM_JOIN", "AVERAGE_FILTER"},
}

NODE_DISPLAY_NAMES = {
    "RESULT_DISPATCHER": "Result Dispatcher",
    "ARTICLE_SPLITTER": "Article Splitter",
    "YEAR_FILTER": "Year Filter",
    "LANGUAGE_FILTER": "Language Filter",
    "BIOGRAPHY_FILTER": "Biography Filter",
    "IMAGE_DOWNLOADER": "Image Downloader",
    "TOKENIZER": "Tokenizer",
    "UNIQUE_WORDS_FILTER": "Unique Words Filter",
    "HASHER": "Hasher",
    "WORD_COUNTER": "Word Counter",
    "JOIN_TOP_20": "Join Top 20",
    "SUM_HASHER": "Sum Hasher",
    "SUM": "Sum",
    "SUM_JOIN": "Sum Join",
    "AVERAGE_FILTER": "Average Filter",
}

NODE_ORDER = [
    "ARTICLE_SPLITTER",
    "YEAR_FILTER",
    "LANGUAGE_FILTER",
    "BIOGRAPHY_FILTER",
    "IMAGE_DOWNLOADER",
    "TOKENIZER",
    "UNIQUE_WORDS_FILTER",
    "HASHER",
    "WORD_COUNTER",
    "JOIN_TOP_20",
    "SUM_HASHER",
    "SUM",
    "SUM_JOIN",
    "AVERAGE_FILTER",
]

CLIENT_RESPONSES_QUEUE = "client_responses_queue"


def generate_rabbitmq():
    return """  rabbitmq:
    build:
      context: ./src/rabbitmq
      dockerfile: Dockerfile
    container_name: rabbitmq
    environment:
    - RABBITMQ_LOG_LEVELS=error
    healthcheck:
      interval: 5s
      retries: 10
      start_period: 50s
      test: rabbitmq-diagnostics check_port_connectivity
      timeout: 3s
    ports:
    - 5672:5672
    - 15672:15672
    networks:
      default:
        ipv4_address: 172.28.1.2"""


def generate_result_dispatchers(count, wanted_queries, replicas):
    blocks = []
    env = [
        "    - RABBITMQ_HOST=172.28.1.2",
        f"    - CLIENT_RESPONSES_QUEUE={CLIENT_RESPONSES_QUEUE}",
        "    - RESULTS_EXCHANGE_NAME=results_exchange",
        "    - RESULTS_ROUTING_KEY_PREFIX=result_dispatcher",
        "    - QUERIES=" + ",".join(str(q) for q in sorted(wanted_queries)),
        "    - SNAPSHOT_EVERY=1000",
        "    - STATE_DIR=/data/state",
        "    - PYTHONUNBUFFERED=1",
    ]
    eof_replicas = {
        1: replicas.get("LANGUAGE_FILTER", 1),
        2: replicas.get("IMAGE_DOWNLOADER", 1),
        3: replicas.get("WORD_COUNTER", 1),
        4: replicas.get("JOIN_TOP_20", 1),
        5: replicas.get("AVERAGE_FILTER", 1),
    }
    for query in wanted_queries:
        env.append(f"    - Q{query}_EOF_EXPECTED={eof_replicas[query]}")
    for i in range(count):
        blocks.append(f"""  result_dispatcher_{i}:
    build:
      context: ./src/
      dockerfile: result_dispatcher/Dockerfile
    container_name: result_dispatcher_{i}
    depends_on:
      rabbitmq:
        condition: service_healthy
    volumes:
    - ./state/result_dispatcher_{i}:/data/state/result_dispatcher_{i}
    environment:
    - REPLICA_ID={i}
{chr(10).join(env)}""")
    return "\n\n".join(blocks)


def generate_gateway(wanted_queries, replicas, result_dispatcher_count=1):
    queries_str = ",".join(str(q) for q in sorted(wanted_queries))
    env_lines = [
        "    - RABBITMQ_HOST=172.28.1.2",
        "    - OUTPUT_QUEUE=input_queue",
        "    - PYTHONUNBUFFERED=1",
        "    - SERVER_HOST=gateway",
        "    - SERVER_PORT=5678",
        f"    - CLIENT_RESPONSES_QUEUE={CLIENT_RESPONSES_QUEUE}",
        "    - RAW_ARTICLES_QUEUE=raw_articles_queue",
        f"    - QUERIES={queries_str}",
        "    - PERSISTENCE_DIRECTORY=/data/state/gateway",
        "    - SNAPSHOT_EVERY=1000",
    ]
    if 1 in wanted_queries:
        env_lines.append(f"    - Q1_EOF_EXPECTED={result_dispatcher_count}")
    if 2 in wanted_queries:
        env_lines.append(f"    - Q2_EOF_EXPECTED={result_dispatcher_count}")
    if 3 in wanted_queries:
        env_lines.append(f"    - Q3_EOF_EXPECTED={result_dispatcher_count}")
    if 4 in wanted_queries:
        env_lines.append(f"    - Q4_EOF_EXPECTED={result_dispatcher_count}")
    if 5 in wanted_queries:
        env_lines.append(f"    - Q5_EOF_EXPECTED={result_dispatcher_count}")

    env_block = "\n".join(env_lines)
    return f"""  gateway:
    build:
      context: ./src/
      dockerfile: gateway/Dockerfile
    container_name: gateway
    depends_on:
      rabbitmq:
        condition: service_healthy
    volumes:
    - ./state/gateway:/data/state/gateway
    environment:
{env_block}"""


def generate_clients(count, wanted_queries, client_depends_on, row_batch_size=1000, input_files=None):
    queries_str = ",".join(str(q) for q in sorted(wanted_queries))
    dep_lines = "\n".join(f"    - {dep}" for dep in client_depends_on)

    if isinstance(input_files, str):
        input_list = [input_files] * count
    elif input_files:
        input_list = list(input_files)
        if len(input_list) < count:
            input_list.extend([input_list[-1]] * (count - len(input_list)))
    else:
        input_list = ["/datasets"] * count

    blocks = []
    for i in range(count):
        output_volume = "./output:/output" if count == 1 else f"./output/client_{i}:/output"
        input_file = input_list[i]
        blocks.append(f"""  client_{i}:
    build:
      context: ./src/
      dockerfile: client/Dockerfile
    container_name: client_{i}
    depends_on:
{dep_lines}
    environment:
    - INPUT_FILE={input_file}
    - OUTPUT_DIR=/output
    - PYTHONUNBUFFERED=1
    - SERVER_HOST=gateway
    - SERVER_PORT=5678
    - ROW_BATCH_SIZE={row_batch_size}
    - QUERIES={queries_str}
    volumes:
    - ./datasets:/datasets
    - {output_volume}""")
    return "\n\n".join(blocks)


def generate_client(wanted_queries, client_depends_on, row_batch_size=1000, count=1, input_file="/datasets", input_files=None):
    inputs = input_files if input_files is not None else input_file
    return generate_clients(count, wanted_queries, client_depends_on, row_batch_size=row_batch_size, input_files=inputs)


def generate_article_splitters(count):
    blocks = []
    for i in range(count):
        blocks.append(f"""  article_splitter_{i}:
    build:
      context: ./src/
      dockerfile: article_splitter/Dockerfile
    container_name: article_splitter_{i}
    depends_on:
      rabbitmq:
        condition: service_healthy
    environment:
    - BATCH_SIZE=100
    - REPLICA_ID={i}
    - INPUT_QUEUE_NAME=raw_articles_queue
    - YEAR_OUTPUT_QUEUE_NAME=year_filter_queue
    - TOKENIZER_OUTPUT_QUEUE_NAME=tokenizer_queue
    - CONTROL_EXCHANGE_NAME=article_splitter_control
    - CONTROL_ROUTING_KEY=
    - RABBITMQ_HOST=172.28.1.2
    - PREVIOUS_STAGE_REPLICAS=1
    - PYTHONUNBUFFERED=1""")
    return "\n\n".join(blocks)


def _depends_on_block(started, healthy=()):
    """depends_on en formato mapa: healthy -> service_healthy, started -> service_started."""
    lines = [f"      {name}:\n        condition: service_healthy" for name in healthy]
    lines += [f"      {name}:\n        condition: service_started" for name in started]
    return "\n".join(lines)


def generate_year_filters(count, prev_replicas, language_filter_replicas, language_filter_needed=True):
    # El consumidor (language_filter) tiene que arrancar ANTES: un exchange direct descarta
    # lo que se publica si todavia no hay una cola enlazada a la routing key.
    started = [f"article_splitter_{j}" for j in range(prev_replicas)]
    if language_filter_needed:
        started += [f"language_filter_{j}" for j in range(language_filter_replicas)]
    deps = _depends_on_block(started)
    blocks = []
    for i in range(count):
        blocks.append(f"""  year_filter_{i}:
    build:
      context: ./src/
      dockerfile: year_filter/Dockerfile
    container_name: year_filter_{i}
    depends_on:
{deps}
    environment:
    - BATCH_SIZE=100
    - REPLICA_ID={i}
    - INPUT_QUEUE_NAME=year_filter_queue
    - Q1_OUTPUT_EXCHANGE_NAME=article_language_exchange
    - Q1_OUTPUT_ROUTING_KEY_PREFIX=article_language
    - Q1_NEXT_STAGE_REPLICAS={language_filter_replicas}
    - Q2_OUTPUT_QUEUE_NAME=article_sections_queue
    - CONTROL_EXCHANGE_NAME=year_filter_control
    - CONTROL_ROUTING_KEY=
    - RABBITMQ_HOST=172.28.1.2
    - PREVIOUS_STAGE_REPLICAS={prev_replicas}
    - PYTHONUNBUFFERED=1""")
    return "\n\n".join(blocks)


def generate_language_filters(count, prev_replicas):
    deps = _depends_on_block([], healthy=["rabbitmq"])
    blocks = []
    for i in range(count):
        blocks.append(f"""  language_filter_{i}:
    build:
      context: ./src/
      dockerfile: language_filter/Dockerfile
    container_name: language_filter_{i}
    depends_on:
{deps}
    environment:
    - BATCH_SIZE=100
    - REPLICA_ID={i}
    - INPUT_EXCHANGE_NAME=article_language_exchange
    - INPUT_ROUTING_KEY_PREFIX=article_language
    - Q1_OUTPUT_QUEUE_NAME=results_queue
    - CONTROL_EXCHANGE_NAME=language_filter_control
    - CONTROL_ROUTING_KEY=
    - RABBITMQ_HOST=172.28.1.2
    - PREVIOUS_STAGE_REPLICAS={prev_replicas}
    - PYTHONUNBUFFERED=1""")
    return "\n\n".join(blocks)


def generate_biography_filters(count, prev_replicas, image_downloader_replicas, image_downloader_needed=True):
    # Igual que year_filter: image_downloader (consumidor del exchange) arranca antes
    started = [f"year_filter_{j}" for j in range(prev_replicas)]
    if image_downloader_needed:
        started += [f"image_downloader_{j}" for j in range(image_downloader_replicas)]
    deps = _depends_on_block(started)
    blocks = []
    for i in range(count):
        blocks.append(f"""  biography_filter_{i}:
    build:
      context: ./src/
      dockerfile: biography_filter/Dockerfile
    container_name: biography_filter_{i}
    depends_on:
{deps}
    environment:
    - BATCH_SIZE=100
    - REPLICA_ID={i}
    - INPUT_QUEUE_NAME=article_sections_queue
    - Q2_OUTPUT_EXCHANGE_NAME=image_exchange
    - Q2_OUTPUT_ROUTING_KEY_PREFIX=image
    - Q2_NEXT_STAGE_REPLICAS={image_downloader_replicas}
    - CONTROL_EXCHANGE_NAME=biography_filter_control
    - CONTROL_ROUTING_KEY=
    - RABBITMQ_HOST=172.28.1.2
    - PREVIOUS_STAGE_REPLICAS={prev_replicas}
    - PYTHONUNBUFFERED=1""")
    return "\n\n".join(blocks)


def generate_image_downloaders(count, prev_replicas):
    deps = _depends_on_block([], healthy=["rabbitmq"])
    blocks = []
    for i in range(count):
        blocks.append(f"""  image_downloader_{i}:
    build:
      context: ./src/
      dockerfile: image_downloader/Dockerfile
    container_name: image_downloader_{i}
    depends_on:
{deps}
    environment:
    - BATCH_SIZE=100
    - REPLICA_ID={i}
    - INPUT_EXCHANGE_NAME=image_exchange
    - INPUT_ROUTING_KEY_PREFIX=image
    - Q2_OUTPUT_QUEUE_NAME=results_queue
    - CONTROL_EXCHANGE_NAME=image_downloader_control
    - CONTROL_ROUTING_KEY=
    - RABBITMQ_HOST=172.28.1.2
    - PREVIOUS_STAGE_REPLICAS={prev_replicas}
    - PYTHONUNBUFFERED=1""")
    return "\n\n".join(blocks)


def generate_tokenizers(count, prev_replicas):
    splitter_deps = "\n".join(
        f"      article_splitter_{j}:\n        condition: service_started" for j in range(prev_replicas)
    )
    blocks = []
    for i in range(count):
        blocks.append(f"""  tokenizer_{i}:
    build:
      context: ./src/
      dockerfile: tokenizer/Dockerfile
    container_name: tokenizer_{i}
    depends_on:
      rabbitmq:
        condition: service_healthy
{splitter_deps}
    environment:
    - BATCH_SIZE=100
    - REPLICA_ID={i}
    - INPUT_QUEUE_NAME=tokenizer_queue
    - Q3_4_OUTPUT_QUEUE_NAME=words_without_stopwords_queue
    - Q5_SUM_OUTPUT_QUEUE_NAME=abstracts_length_queue
    - Q5_AVERAGE_FILTER_OUTPUT_QUEUE_NAME=recent_queue
    - CONTROL_EXCHANGE_NAME=tokenizer_control
    - CONTROL_ROUTING_KEY=
    - RABBITMQ_HOST=172.28.1.2
    - PREVIOUS_STAGE_REPLICAS={prev_replicas}
    - PYTHONUNBUFFERED=1""")
    return "\n\n".join(blocks)


def generate_unique_words_filters(count, prev_replicas):
    deps = "\n".join(f"    - tokenizer_{j}" for j in range(prev_replicas))
    blocks = []
    for i in range(count):
        blocks.append(f"""  unique_words_filter_{i}:
    build:
      context: ./src/
      dockerfile: unique_words_filter/Dockerfile
    container_name: unique_words_filter_{i}
    depends_on:
{deps}
    environment:
    - BATCH_SIZE=100
    - REPLICA_ID={i}
    - INPUT_QUEUE_NAME=words_without_stopwords_queue
    - Q3_4_OUTPUT_QUEUE_NAME=unique_words_queue
    - CONTROL_EXCHANGE_NAME=unique_words_filter_control
    - CONTROL_ROUTING_KEY=
    - RABBITMQ_HOST=172.28.1.2
    - PREVIOUS_STAGE_REPLICAS={prev_replicas}
    - PYTHONUNBUFFERED=1""")
    return "\n\n".join(blocks)


def generate_hashers(count, prev_replicas, next_replicas):
    deps = "\n".join(f"    - unique_words_filter_{j}" for j in range(prev_replicas))
    blocks = []
    for i in range(count):
        blocks.append(f"""  hasher_{i}:
    build:
      context: ./src/
      dockerfile: hasher/Dockerfile
    container_name: hasher_{i}
    depends_on:
{deps}
    environment:
    - BATCH_SIZE=100
    - REPLICA_ID={i}
    - INPUT_QUEUE_NAME=unique_words_queue
    - OUTPUT_EXCHANGE_NAME=affinity_words_exchange
    - OUTPUT_ROUTING_KEY_PREFIX=affinity_words
    - CONTROL_EXCHANGE_NAME=hasher_control
    - CONTROL_ROUTING_KEY=
    - RABBITMQ_HOST=172.28.1.2
    - PREVIOUS_STAGE_REPLICAS={prev_replicas}
    - NEXT_STAGE_REPLICAS={next_replicas}
    - STATE_DIR=/data/state/worker_{i}
    - SNAPSHOT_EVERY=1000
    - PYTHONUNBUFFERED=1
    volumes:
    - ./state/word_counter_{i}:/data/state/worker_{i}""")
    return "\n\n".join(blocks)


def generate_word_counters(count, prev_replicas, next_replicas):
    deps = "\n".join(f"    - hasher_{j}" for j in range(prev_replicas))
    blocks = []
    for i in range(count):
        blocks.append(f"""  word_counter_{i}:
    build:
      context: ./src/
      dockerfile: word_counter/Dockerfile
    container_name: word_counter_{i}
    depends_on:
{deps}
    environment:
    - BATCH_SIZE=100
    - REPLICA_ID={i}
    - INPUT_EXCHANGE_NAME=affinity_words_exchange
    - INPUT_EXCHANGE_PREFIX=affinity_words
    - RESULTS_QUEUE_NAME=results_queue
    - TOP_EXCHANGE_NAME=client_affinity_exchange
    - TOP_EXCHANGE_RK_PREFIX=client_affinity
    - CONTROL_EXCHANGE_NAME=word_counter_control
    - CONTROL_ROUTING_KEY=
    - RABBITMQ_HOST=172.28.1.2
    - PREVIOUS_STAGE_REPLICAS={prev_replicas}
    - NEXT_STAGE_REPLICAS={next_replicas}
    - STATE_DIR=/data/state/worker_{i}
    - SNAPSHOT_EVERY=1000
    - PYTHONUNBUFFERED=1
    volumes:
    - ./state/word_counter_{i}:/data/state/worker_{i}""")
    return "\n\n".join(blocks)


def generate_join_top_20(count, prev_replicas):
    deps = "\n".join(f"    - word_counter_{j}" for j in range(prev_replicas))
    blocks = []
    for i in range(count):
        blocks.append(f"""  join_top_20_{i}:
    build:
      context: ./src/
      dockerfile: join_top_20/Dockerfile
    container_name: join_top_20_{i}
    depends_on:
{deps}
    environment:
    - BATCH_SIZE=100
    - REPLICA_ID={i}
    - INPUT_EXCHANGE_NAME=client_affinity_exchange
    - INPUT_EXCHANGE_PREFIX=client_affinity
    - RESULTS_QUEUE_NAME=results_queue
    - CONTROL_EXCHANGE_NAME=join_top_20_control
    - CONTROL_ROUTING_KEY=
    - RABBITMQ_HOST=172.28.1.2
    - PREVIOUS_STAGE_REPLICAS={prev_replicas}
    - PYTHONUNBUFFERED=1
    volumes:
      - ./state:/data/state""")
    return "\n\n".join(blocks)


def generate_sum_hashers(count, tokenizer_replicas, sum_replicas):
    deps_lines = ["      rabbitmq:\n        condition: service_healthy"]
    for j in range(tokenizer_replicas):
        deps_lines.append(f"      tokenizer_{j}:\n        condition: service_started")
    deps_block = "\n".join(deps_lines)

    blocks = []
    for i in range(count):
        blocks.append(f"""  sum_hasher_{i}:
    build:
      context: ./src/
      dockerfile: sum_hasher/Dockerfile
    container_name: sum_hasher_{i}
    depends_on:
{deps_block}
    environment:
    - REPLICA_ID={i}
    - INPUT_QUEUE_NAME=abstracts_length_queue
    - OUTPUT_EXCHANGE_NAME=affinity_articles_exchange
    - OUTPUT_ROUTING_KEY_PREFIX=affinity_articles
    - CONTROL_EXCHANGE_NAME=sum_hasher_control
    - CONTROL_ROUTING_KEY=
    - RABBITMQ_HOST=172.28.1.2
    - PREVIOUS_STAGE_REPLICAS={tokenizer_replicas}
    - NEXT_STAGE_REPLICAS={sum_replicas}
    - BATCH_SIZE=100
    - PYTHONUNBUFFERED=1""")
    return "\n\n".join(blocks)


def generate_sums(count, prev_replicas, sum_join_amount):
    deps_lines = [
        "      rabbitmq:\n        condition: service_healthy"
    ]
    for j in range(prev_replicas):
        deps_lines.append(f"      sum_hasher_{j}:\n        condition: service_started")
    for j in range(sum_join_amount):
        deps_lines.append(f"      sum_join_{j}:\n        condition: service_started")
    deps_block = "\n".join(deps_lines)

    blocks = []
    for i in range(count):
        blocks.append(f"""  sum_{i}:
    build:
      context: ./src/
      dockerfile: sum/Dockerfile
    container_name: sum_{i}
    depends_on:
{deps_block}
    environment:
    - RABBITMQ_HOST=172.28.1.2
    - REPLICA_ID={i}
    - PREVIOUS_STAGE_REPLICAS={prev_replicas}
    - INPUT_EXCHANGE_NAME=affinity_articles_exchange
    - INPUT_EXCHANGE_PREFIX=affinity_articles
    - SUM_JOIN_EXCHANGE=sum_join
    - SUM_JOIN_AMOUNT={sum_join_amount}
    - BATCH_SIZE=100
    - PYTHONUNBUFFERED=1
    volumes:
        - ./state:/data/state""")
    return "\n\n".join(blocks)


def generate_sum_joins(count, prev_replicas, avg_filter_amount):
    deps_lines = [
        "      rabbitmq:\n        condition: service_healthy"
    ]
    for j in range(avg_filter_amount):
        deps_lines.append(f"      average_filter_{j}:\n        condition: service_started")
    deps_block = "\n".join(deps_lines)

    blocks = []
    for i in range(count):
        blocks.append(f"""  sum_join_{i}:
    build:
      context: ./src/
      dockerfile: sum_join/Dockerfile
    container_name: sum_join_{i}
    depends_on:
{deps_block}
    environment:
    - RABBITMQ_HOST=172.28.1.2
    - REPLICA_ID={i}
    - PREVIOUS_STAGE_REPLICAS={prev_replicas}
    - SUM_JOIN_EXCHANGE=sum_join
    - AVERAGE_EXCHANGE=average
    - AVERAGE_FILTER_AMOUNT={avg_filter_amount}
    - BATCH_SIZE=10
    - PYTHONUNBUFFERED=1
    volumes:
      - ./state:/data/state""")
    return "\n\n".join(blocks)


def generate_average_filters(count, tokenizer_replicas, sum_join_amount):
    blocks = []
    for i in range(count):
        store_path = f"/tmp/average_filter_store_{i}" if count > 1 else "/tmp/average_filter_store"
        blocks.append(f"""  average_filter_{i}:
    build:
      context: ./src/
      dockerfile: average_filter/Dockerfile
    container_name: average_filter_{i}
    depends_on:
      rabbitmq:
        condition: service_healthy
    environment:
    - RABBITMQ_HOST=172.28.1.2
    - BATCH_SIZE=10
    - REPLICA_ID={i}
    - CONTROL_EXCHANGE_NAME=average_filter_control
    - RECENT_QUEUE_NAME=recent_queue
    - AVERAGE_EXCHANGE=average
    - RESULTS_QUEUE_NAME=results_queue
    - TOKENIZER_REPLICAS={tokenizer_replicas}
    - SUM_JOIN_AMOUNT={sum_join_amount}
    - STATE_ROOT=/data/state
    - STORE_PATH={store_path}
    - PYTHONUNBUFFERED=1
    volumes:
    - ./state/average_filter_{i}:/data/state/average_filter_{i}
    - ./state/average_filter_{i}:{store_path}""")
    return "\n\n".join(blocks)


def generate_watchdogs(
    count,
    watchlist,
    udp_port=9000,
    log_heartbeats=False,
    heartbeat_interval=1.0,
    heartbeat_timeout=5.0,
    initial_grace_period=5.0,
    revive_grace_period=5.0,
    election_timeout=2.0,
    heartbeat_timeouts=None,
):
    if count <= 0:
        return ""
    watchlist_str = ",".join(watchlist)
    targets_str = ",".join(f"watchdog_{j}:{udp_port}" for j in range(count))
    log_env = "\n    - HEARTBEAT_LOG_INTERVALS=1" if log_heartbeats else ""
    if isinstance(heartbeat_timeouts, dict):
        timeouts_str = ",".join(f"{k}={v}" for k, v in heartbeat_timeouts.items())
    else:
        timeouts_str = (heartbeat_timeouts or "").strip()
    timeouts_env = f"\n    - HEARTBEAT_TIMEOUTS={timeouts_str}" if timeouts_str else ""
    blocks = []
    for i in range(count):
        blocks.append(f"""  watchdog_{i}:
    build:
      context: ./src/
      dockerfile: watchdog/Dockerfile
    container_name: watchdog_{i}
    depends_on:
      rabbitmq:
        condition: service_healthy
    volumes:
    - /var/run/docker.sock:/var/run/docker.sock
    environment:
    - RABBITMQ_HOST=172.28.1.2
    - REPLICA_ID={i}
    - TOTAL_WATCHDOGS={count}
    - HEARTBEAT_INTERVAL={heartbeat_interval}
    - HEARTBEAT_TIMEOUT={heartbeat_timeout}{timeouts_env}
    - INITIAL_GRACE_PERIOD={initial_grace_period}
    - REVIVE_GRACE_PERIOD={revive_grace_period}
    - ELECTION_TIMEOUT={election_timeout}
    - HEARTBEAT_TARGETS={targets_str}
    - HEARTBEAT_UDP_PORT={udp_port}{log_env}
    - WATCHDOG_EXCHANGE_NAME=watchdog_exchange
    - WATCHLIST={watchlist_str}
    - PYTHONUNBUFFERED=1
    networks:
      default:
        ipv4_address: 172.28.1.{10 + i}""")
    return "\n\n".join(blocks)


def inject_worker_heartbeat_env(service_block, targets_str, interval=1.0, log_heartbeats=False):
    if not targets_str:
        return service_block
    lines = service_block.splitlines()
    result = []
    current_container = None
    for line in lines:
        stripped = line.strip()
        if stripped.startswith("container_name:"):
            current_container = stripped.split(":", 1)[1].strip()
        result.append(line)
        if stripped == "environment:" and current_container:
            result.append(f"    - SERVICE_NAME={current_container}")
            result.append(f"    - HEARTBEAT_TARGETS={targets_str}")
            result.append(f"    - HEARTBEAT_INTERVAL={interval}")
            if log_heartbeats:
                result.append("    - HEARTBEAT_LOG_INTERVALS=1")
    return "\n".join(result)


def inject_result_affinity_env(service_block, dispatcher_count):
    lines = service_block.splitlines()
    result = []
    current_container = None
    for line in lines:
        stripped = line.strip()
        if stripped.startswith("container_name:"):
            current_container = stripped.split(":", 1)[1].strip()
        result.append(line)
        if (
            stripped == "environment:"
            and current_container
            and (
                current_container.startswith("language_filter_")
                or current_container.startswith("image_downloader_")
                or current_container.startswith("word_counter_")
                or current_container.startswith("join_top_20_")
                or current_container.startswith("average_filter_")
            )
        ):
            result.append("    - RESULTS_EXCHANGE_NAME=results_exchange")
            result.append(f"    - RESULT_DISPATCHERS={dispatcher_count}")
    return "\n".join(result)


def generate_compose(
    wanted_queries,
    replicas,
    row_batch_size=1000,
    client_count=1,
    input_files=None,
    input_file=None,
    watchdog_count=3,
    log_heartbeats=False,
    heartbeat_interval=1.0,
    heartbeat_timeout=5.0,
    initial_grace_period=5.0,
    revive_grace_period=5.0,
    election_timeout=2.0,
    heartbeat_timeouts="word_counter=6.0,image_downloader=6.0",
):
    inputs = input_files if input_files is not None else (input_file or "/datasets")
    needed_nodes = set()
    for q in wanted_queries:
        needed_nodes.update(QUERY_NODES[q])

    client_depends = ["gateway"]
    worker_containers = ["gateway"]
    result_dispatcher_count = replicas.get("RESULT_DISPATCHER", 1)
    for i in range(result_dispatcher_count):
        worker_containers.append(f"result_dispatcher_{i}")
        client_depends.append(f"result_dispatcher_{i}")
    for node in NODE_ORDER:
        if node in needed_nodes:
            count = replicas.get(node, 1)
            service_prefix = node.lower()
            for i in range(count):
                container_name = f"{service_prefix}_{i}"
                client_depends.append(container_name)
                worker_containers.append(container_name)

    services = []
    services.append(generate_clients(client_count, wanted_queries, client_depends, row_batch_size=row_batch_size, input_files=inputs))
    services.append(generate_gateway(wanted_queries, replicas, result_dispatcher_count))
    services.append(generate_rabbitmq())
    services.append(generate_result_dispatchers(result_dispatcher_count, wanted_queries, replicas))

    if "ARTICLE_SPLITTER" in needed_nodes:
        services.append(generate_article_splitters(replicas["ARTICLE_SPLITTER"]))

    if "YEAR_FILTER" in needed_nodes:
        services.append(generate_year_filters(replicas["YEAR_FILTER"], replicas["ARTICLE_SPLITTER"], replicas.get("LANGUAGE_FILTER", 1), "LANGUAGE_FILTER" in needed_nodes))

    if "LANGUAGE_FILTER" in needed_nodes:
        services.append(generate_language_filters(replicas["LANGUAGE_FILTER"], replicas["YEAR_FILTER"]))

    if "BIOGRAPHY_FILTER" in needed_nodes:
        services.append(generate_biography_filters(replicas["BIOGRAPHY_FILTER"], replicas["YEAR_FILTER"], replicas.get("IMAGE_DOWNLOADER", 1), "IMAGE_DOWNLOADER" in needed_nodes))

    if "IMAGE_DOWNLOADER" in needed_nodes:
        services.append(generate_image_downloaders(replicas["IMAGE_DOWNLOADER"], replicas["BIOGRAPHY_FILTER"]))

    if "TOKENIZER" in needed_nodes:
        services.append(generate_tokenizers(replicas["TOKENIZER"], replicas["ARTICLE_SPLITTER"]))

    if "UNIQUE_WORDS_FILTER" in needed_nodes:
        services.append(generate_unique_words_filters(replicas["UNIQUE_WORDS_FILTER"], replicas["TOKENIZER"]))

    if "HASHER" in needed_nodes:
        services.append(generate_hashers(replicas["HASHER"], replicas["UNIQUE_WORDS_FILTER"], replicas["WORD_COUNTER"]))

    if "WORD_COUNTER" in needed_nodes:
        next_top_replicas = replicas.get("JOIN_TOP_20", 1) if "JOIN_TOP_20" in needed_nodes else 1
        services.append(generate_word_counters(replicas["WORD_COUNTER"], replicas["HASHER"], next_top_replicas))

    if "JOIN_TOP_20" in needed_nodes:
        services.append(generate_join_top_20(replicas["JOIN_TOP_20"], replicas["WORD_COUNTER"]))

    if "SUM_HASHER" in needed_nodes:
        services.append(generate_sum_hashers(replicas["SUM_HASHER"], replicas["TOKENIZER"], replicas["SUM"]))

    if "SUM" in needed_nodes:
        services.append(generate_sums(replicas["SUM"], replicas["SUM_HASHER"], replicas["SUM_JOIN"]))

    if "SUM_JOIN" in needed_nodes:
        services.append(generate_sum_joins(replicas["SUM_JOIN"], replicas["SUM"], replicas["AVERAGE_FILTER"]))

    if "AVERAGE_FILTER" in needed_nodes:
        services.append(generate_average_filters(replicas["AVERAGE_FILTER"], replicas["TOKENIZER"], replicas["SUM_JOIN"]))

    # Inyectamos monitoreo de heartbeats UDP en gateway y todos los workers (excluimos client y rabbitmq)
    heartbeat_targets = ",".join(f"watchdog_{i}:9000" for i in range(watchdog_count))
    if heartbeat_targets:
        services[1] = inject_worker_heartbeat_env(
            services[1], heartbeat_targets, interval=heartbeat_interval, log_heartbeats=log_heartbeats
        )
        services[3:] = [
            inject_worker_heartbeat_env(
                s, heartbeat_targets, interval=heartbeat_interval, log_heartbeats=log_heartbeats
            )
            for s in services[3:]
        ]

    services[3:] = [
        inject_result_affinity_env(s, result_dispatcher_count)
        for s in services[3:]
    ]

    watchdogs_block = generate_watchdogs(
        watchdog_count,
        worker_containers,
        log_heartbeats=log_heartbeats,
        heartbeat_interval=heartbeat_interval,
        heartbeat_timeout=heartbeat_timeout,
        initial_grace_period=initial_grace_period,
        revive_grace_period=revive_grace_period,
        election_timeout=election_timeout,
        heartbeat_timeouts=heartbeat_timeouts,
    )
    if watchdogs_block:
        services.append(watchdogs_block)

    content = "services:\n" + "\n\n".join(services) + "\n"
    if watchdog_count > 0:
        content += """
networks:
  default:
    ipam:
      config:
      - subnet: 172.28.0.0/16
        ip_range: 172.28.0.0/24
"""
    return content


def get_wanted_queries_interactive():
    print("=== Selección de Queries ===")
    queries = []
    for i in range(1, 6):
        while True:
            choice = input(f"¿Ejecutar Q{i}? [Y/n]: ").strip().lower()
            if choice in ("y", "yes", "s", "si", ""):
                queries.append(i)
                break
            elif choice in ("n", "no"):
                break
            else:
                print("Por favor, responda 'y' o 'n'.")
    return queries


def get_wanted_nodes_interactive(node, default=1):
    display_name = NODE_DISPLAY_NAMES.get(node, node)
    while True:
        val = input(f"¿Cuántas instancias de {display_name} ({node}) desea ejecutar? [{default}]: ").strip()
        if not val:
            return default
        try:
            n = int(val)
            if n > 0:
                return n
            print("Por favor, ingrese un número mayor a 0.")
        except ValueError:
            print("Por favor, ingrese un número entero válido.")


def parse_replicas_arg(replica_args):
    result = {}
    if not replica_args:
        return result
    for item in replica_args:
        if "=" in item:
            key, val = item.split("=", 1)
            node_key = key.strip().upper()
            try:
                result[node_key] = int(val.strip())
            except ValueError:
                print(f"Error: la cantidad para '{key}' debe ser un entero.")
                sys.exit(1)
        else:
            print(f"Error: formato de réplica inválido '{item}', use NODO=CANTIDAD.")
            sys.exit(1)
    return result


def main():
    parser = argparse.ArgumentParser(
        description="Generador interactivo y CLI de docker-compose.yaml según queries y réplicas deseadas."
    )
    parser.add_argument(
        "-q", "--queries",
        nargs="+",
        type=int,
        choices=[1, 2, 3, 4, 5],
        help="Lista de números de queries a ejecutar (ej: -q 1 2 5)"
    )
    parser.add_argument(
        "-r", "--replicas",
        nargs="+",
        help="Réplicas por nodo en formato NODO=CANTIDAD (ej: -r TOKENIZER=3 HASHER=2 WORD_COUNTER=2 RESULT_DISPATCHER=2)"
    )
    parser.add_argument(
        "-c", "--clients",
        type=int,
        default=1,
        help="Cantidad de clientes a ejecutar (default: 1)"
    )
    parser.add_argument(
        "-w", "--watchdogs",
        type=int,
        default=3,
        help="Cantidad de réplicas de Watchdog a ejecutar (default: 3)"
    )
    parser.add_argument(
        "-i", "--inputs", "--input-file",
        nargs="+",
        default=None,
        help="Ruta(s) de INPUT_FILE para los clientes (ej: -i /datasets/pruebas /datasets/5). Si se pasa una sola, se usa para todos; si se pasan varias, se asigna una por cliente."
    )
    parser.add_argument(
        "-b", "--batch-size",
        type=int,
        default=1000,
        help="ROW_BATCH_SIZE del cliente (default: 1000)"
    )
    parser.add_argument(
        "-o", "--output",
        default="docker-compose.yaml",
        help="Ruta del archivo docker-compose.yaml de salida (default: docker-compose.yaml)"
    )
    parser.add_argument(
        "-y", "--yes",
        action="store_true",
        help="Aceptar valores por defecto (1 réplica) para nodos no especificados sin preguntar."
    )
    parser.add_argument(
        "--log-heartbeats",
        action="store_true",
        help="Habilita HEARTBEAT_LOG_INTERVALS=1 en los nodos para loguear los tiempos entre envíos de heartbeats."
    )
    parser.add_argument(
        "--heartbeat-interval",
        type=float,
        default=1.0,
        help="Intervalo de emisión de heartbeats (y chequeo de timeouts) en segundos (default: 1.0)"
    )
    parser.add_argument(
        "--heartbeat-timeout",
        type=float,
        default=5.0,
        help="Tiempo máximo sin recibir heartbeats antes de detectar una caída en segundos (default: 5.0)"
    )
    parser.add_argument(
        "--election-timeout",
        type=float,
        default=2.0,
        help="Timeout de elección Bully en los watchdogs en segundos (default: 2.0)"
    )
    parser.add_argument(
        "--initial-grace-period",
        type=float,
        default=5.0,
        help="Período de gracia inicial en los watchdogs al arrancar en segundos (default: 5.0)"
    )
    parser.add_argument(
        "--revive-grace-period",
        type=float,
        default=5.0,
        help="Período de gracia tras reiniciar un contenedor en los watchdogs en segundos (default: 5.0)"
    )
    parser.add_argument(
        "--service-timeouts",
        type=str,
        default="word_counter=6.0,image_downloader=6.0",
        help="Timeouts de heartbeat por servicio o prefijo (ej: word_counter=6.0,sum=4.0)"
    )

    args = parser.parse_args()

    # Selección de queries
    if args.queries is not None:
        wanted_queries = sorted(list(set(args.queries)))
    else:
        wanted_queries = get_wanted_queries_interactive()

    if not wanted_queries:
        print("Error: No se seleccionó ninguna query. Terminando.")
        sys.exit(1)

    print(f"\nQueries seleccionadas: {[f'Q{q}' for q in wanted_queries]}")

    # Determinar qué nodos son necesarios
    needed_nodes = set()
    for q in wanted_queries:
        needed_nodes.update(QUERY_NODES[q])

    # Parsear réplicas pasadas por CLI
    cli_replicas = parse_replicas_arg(args.replicas)

    # Replicas finales
    replicas = {}
    is_interactive = sys.stdin.isatty() and not args.yes
    print("\n=== Configuración de Réplicas ===")
    for node in NODE_ORDER:
        if node in needed_nodes:
            if node in cli_replicas:
                replicas[node] = cli_replicas[node]
                print(f"{NODE_DISPLAY_NAMES[node]} ({node}): {replicas[node]} instancias (especificado por CLI)")
            elif is_interactive:
                default_count = 1
                replicas[node] = get_wanted_nodes_interactive(node, default=default_count)
            else:
                replicas[node] = 1
                print(f"{NODE_DISPLAY_NAMES[node]} ({node}): 1 instancia (default)")

    if "RESULT_DISPATCHER" in cli_replicas:
        result_dispatcher_count = cli_replicas["RESULT_DISPATCHER"]
        print(f"Result Dispatcher (RESULT_DISPATCHER): {result_dispatcher_count} instancias (especificado por CLI)")
    elif is_interactive:
        result_dispatcher_count = get_wanted_nodes_interactive("RESULT_DISPATCHER")
    else:
        result_dispatcher_count = 1
        print("Result Dispatcher (RESULT_DISPATCHER): 1 instancia (default)")
    replicas["RESULT_DISPATCHER"] = result_dispatcher_count

    # Determinar cantidad de clientes
    if "CLIENT" in cli_replicas:
        client_count = cli_replicas["CLIENT"]
    elif args.inputs and len(args.inputs) > 1 and args.clients == 1:
        client_count = len(args.inputs)
    elif args.clients != 1:
        client_count = args.clients
    elif is_interactive:
        while True:
            val = input("¿Cuántos clientes desea ejecutar? [1]: ").strip()
            if not val:
                client_count = 1
                break
            try:
                n = int(val)
                if n > 0:
                    client_count = n
                    break
                print("Por favor, ingrese un número mayor a 0.")
            except ValueError:
                print("Por favor, ingrese un número entero válido.")
    else:
        client_count = args.clients

    # Determinar datasets (INPUT_FILE) para los clientes
    input_files = []
    if args.inputs:
        input_files = list(args.inputs)
    elif is_interactive and client_count > 1:
        same = input("¿Desea usar el mismo dataset para todos los clientes? [Y/n]: ").strip().lower()
        if same in ("n", "no"):
            for i in range(client_count):
                path = input(f"Ruta de INPUT_FILE para client_{i} [/datasets]: ").strip()
                input_files.append(path if path else "/datasets")
        else:
            path = input("Ruta de INPUT_FILE para los clientes [/datasets]: ").strip()
            input_files = [path if path else "/datasets"] * client_count
    elif is_interactive:
        path = input("Ruta de INPUT_FILE para el cliente [/datasets]: ").strip()
        input_files = [path if path else "/datasets"]
    else:
        input_files = ["/datasets"] * client_count

    if len(input_files) < client_count:
        input_files.extend([input_files[-1]] * (client_count - len(input_files)))

    # Determinar cantidad de watchdogs
    if "WATCHDOG" in cli_replicas:
        watchdog_count = cli_replicas["WATCHDOG"]
    elif args.watchdogs != 3:
        watchdog_count = args.watchdogs
    elif is_interactive:
        while True:
            val = input("¿Cuántos watchdogs desea ejecutar? [3]: ").strip()
            if not val:
                watchdog_count = 3
                break
            try:
                n = int(val)
                if n >= 0:
                    watchdog_count = n
                    break
                print("Por favor, ingrese un número mayor o igual a 0.")
            except ValueError:
                print("Por favor, ingrese un número entero válido.")
    else:
        watchdog_count = args.watchdogs

    # Generar contenido
    compose_content = generate_compose(
        wanted_queries,
        replicas,
        row_batch_size=args.batch_size,
        client_count=client_count,
        input_files=input_files,
        watchdog_count=watchdog_count,
        log_heartbeats=args.log_heartbeats,
        heartbeat_interval=args.heartbeat_interval,
        heartbeat_timeout=args.heartbeat_timeout,
        initial_grace_period=args.initial_grace_period,
        revive_grace_period=args.revive_grace_period,
        election_timeout=args.election_timeout,
        heartbeat_timeouts=args.service_timeouts,
    )

    # Determinar ruta destino
    output_path = args.output
    # Si no se pasó directorio absoluto y output es "docker-compose.yaml", verificar si estamos en repo root o en python/
    if output_path == "docker-compose.yaml" and os.path.isdir("python") and not os.path.exists("src"):
        output_path = os.path.join("python", "docker-compose.yaml")

    with open(output_path, "w") as f:
        f.write(compose_content)

    print(f"\n¡Éxito! Archivo docker-compose generado correctamente en: {output_path}")
    print("\nResumen de la configuración generada:")
    print(f"  Clientes ({client_count}):")
    for i in range(client_count):
        print(f"    - client_{i}: {input_files[i]}")
    print(f"  Queries: {', '.join(f'Q{q}' for q in wanted_queries)}")
    print(f"  Watchdogs: {watchdog_count}")
    print(f"  Result Dispatchers: {replicas['RESULT_DISPATCHER']}")
    print("  Nodos y réplicas:")
    for node in NODE_ORDER:
        if node in needed_nodes:
            print(f"    - {NODE_DISPLAY_NAMES[node]} ({node}): {replicas[node]}")


if __name__ == "__main__":
    main()