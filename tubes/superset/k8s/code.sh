# Shared by the initial installation and subsequent releases. Run in this directory.
code=(postgres.sh pg_hba.conf serve.sh sync_dashboard.py superset_config.py ../provision_dashboard.py)
files=()
for file in "${code[@]}"; do
    files+=("--from-file=$file")
done
if command -v sha256sum >/dev/null; then
    sum=(sha256sum)
else
    sum=(shasum -a 256)
fi
config_hash=$("${sum[@]}" "${code[@]}" | "${sum[@]}" | cut -d' ' -f1)
