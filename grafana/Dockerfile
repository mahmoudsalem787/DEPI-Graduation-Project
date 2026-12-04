FROM grafana/grafana:11.2.0

ENV GF_PATHS_PLUGINS=/opt/grafana/plugins

USER root
RUN mkdir -p "$GF_PATHS_PLUGINS" \
    && grafana cli --pluginsDir "$GF_PATHS_PLUGINS" plugins install grafana-clickhouse-datasource 4.14.0 \
    && chown -R 472:0 "$GF_PATHS_PLUGINS"
USER grafana
