#!/bin/sh
set -eu
cd "$(dirname "$0")/.."

mode=${1:-all}
case "$mode" in
    all|--deps-only|--deploy-only) ;;
    *)
        printf '%s\n' 'Usage: sh scripts/sis4-up.sh [--deps-only|--deploy-only]' >&2
        exit 2
        ;;
esac

lab_dir=$PWD/.tools/sis4
kubeconfig=$lab_dir/kubeconfig
kind_bin=$PWD/.tools/bin/kind-v0.31.0
node_image=kindest/node:v1.35.0@sha256:452d707d4862f52530247495d180205e029056831160e22870e37e3f6c1ac31f
mkdir -p "$lab_dir" "$(dirname "$kind_bin")"

hash_file() {
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$1" | awk '{print $1}'
    else
        shasum -a 256 "$1" | awk '{print $1}'
    fi
}

kube() {
    kubectl --kubeconfig "$kubeconfig" --context kind-sis4 "$@"
}

if [ ! -x "$kind_bin" ]; then
    case "$(uname -s)" in
        Darwin) kind_os=darwin ;;
        Linux) kind_os=linux ;;
        *) printf '%s\n' 'SIS4 kind setup supports macOS or Linux.' >&2; exit 1 ;;
    esac
    case "$(uname -m)" in
        arm64|aarch64) kind_arch=arm64 ;;
        x86_64|amd64) kind_arch=amd64 ;;
        *) printf '%s\n' 'SIS4 kind setup requires ARM64 or AMD64.' >&2; exit 1 ;;
    esac
    release=https://github.com/kubernetes-sigs/kind/releases/download/v0.31.0/kind-$kind_os-$kind_arch
    download=$(mktemp "$lab_dir/kind.XXXXXX")
    trap 'rm -f "$download"' EXIT
    curl -fsSL --retry 2 --connect-timeout 15 --max-time 120 "$release" -o "$download"
    checksum=$(curl -fsSL --retry 2 --connect-timeout 15 --max-time 60 "$release.sha256sum")
    expected=$(printf '%s\n' "$checksum" | awk '{print $1}')
    if [ "$(hash_file "$download")" != "$expected" ]; then
        printf '%s\n' 'kind checksum verification failed.' >&2
        exit 1
    fi
    chmod +x "$download"
    mv "$download" "$kind_bin"
    trap - EXIT
fi

if [ "$mode" != --deploy-only ]; then
    clusters=$("$kind_bin" get clusters)
    if printf '%s\n' "$clusters" | grep -Fxq sis4; then
        if [ ! -s "$kubeconfig" ]; then
            printf '%s\n' "A cluster named sis4 already exists without $kubeconfig." >&2
            exit 1
        fi
    else
        "$kind_bin" create cluster --name sis4 --config k8s/sis4/kind.yaml \
            --image "$node_image" --kubeconfig "$kubeconfig" --wait 180s
    fi

    kube apply -f k8s/sis4/namespace.yaml -f k8s/sis4/postgres.yaml \
        -f k8s/sis4/redis.yaml -f k8s/sis4/kafka.yaml
    docker build -f docker/MinIO.Dockerfile -t sis4-minio:local .
    "$kind_bin" load docker-image sis4-minio:local --name sis4
    kube apply -f k8s/sis4/minio.yaml

    components=$lab_dir/metrics-server-v0.8.0.yaml
    metrics_checksum=ff64d1a13b9ac3b0635f0dd985815fb44c23eed4706c04e5db1daadf6bc0a83b
    if [ ! -s "$components" ] || [ "$(hash_file "$components")" != "$metrics_checksum" ]; then
        url=https://github.com/kubernetes-sigs/metrics-server/releases/download/v0.8.0/components.yaml
        download=$(mktemp "$lab_dir/metrics-server.XXXXXX")
        trap 'rm -f "$download"' EXIT
        curl -fsSL --retry 2 --connect-timeout 15 --max-time 90 "$url" -o "$download"
        if [ "$(hash_file "$download")" != "$metrics_checksum" ]; then
            printf '%s\n' 'metrics-server manifest checksum verification failed.' >&2
            exit 1
        fi
        mv "$download" "$components"
        trap - EXIT
    fi
    # kind's local kubelet serving certificates require this lab-only setting.
    awk '/- --cert-dir=\/tmp/ {print "        - --kubelet-insecure-tls"} {print}' \
        "$components" | kube apply -f -
    kube -n kube-system rollout status deployment/metrics-server --timeout=180s
    kube -n sis4 wait --for=condition=Available deployment/postgres deployment/redis \
        deployment/kafka deployment/minio --timeout=180s
    kube -n sis4 exec deployment/kafka -- /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server localhost:9092 --create --if-not-exists \
        --topic sis4-image-jobs-v1 --partitions 3 --replication-factor 1
fi

if [ "$mode" != --deps-only ]; then
    kube get node sis4-control-plane >/dev/null
    docker build -f docker/SIS4.Dockerfile -t sis4-image-service:local .
    "$kind_bin" load docker-image sis4-image-service:local --name sis4
    kube apply -f k8s/sis4/api.yaml -f k8s/sis4/hpa.yaml
    # A rebuilt local tag requires a fresh pod even when the YAML is identical.
    kube -n sis4 rollout restart deployment/api
    kube -n sis4 rollout status deployment/api --timeout=180s
    kube apply -f k8s/sis4/image-worker.yaml
    kube -n sis4 rollout restart deployment/image-worker
    kube -n sis4 rollout status deployment/image-worker --timeout=180s
fi

printf 'Kubeconfig: %s\n' "$kubeconfig"
kube -n sis4 get deployments,services,hpa,pvc
