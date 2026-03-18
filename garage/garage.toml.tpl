metadata_dir = "/storage/metadata"
data_dir = "/storage/data"
db_engine = "{{ .Engine }}"

replication_factor = {{ .Replicas }}

# consistency_mode = "degraded"

rpc_bind_addr = "[::]:3901"
rpc_public_addr = "{{ .Host }}:3901"
# общий между всеми узлами кластера, создавать через
# openssl rand -hex 32
rpc_secret = "{{ .RpcSecret }}"

[s3_api]
s3_region = "garage"
api_bind_addr = "[::]:3900"
root_domain = ".s3.garage.localhost"

[s3_web]
bind_addr = "[::]:3902"
root_domain = ".web.garage.localhost"
index = "index.html"

[k2v_api]
api_bind_addr = "[::]:3904"

[admin]
api_bind_addr = "[::]:3903"
# токен для admin API, генерируется
# openssl rand -base64 32
admin_token = "{{ .AdminToken }}"
# Bearer токен для метрик
# генерится как и admin_token
metrics_token = "..."
