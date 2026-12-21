// Команда corecheck проверяет ядро по протоколу core.proto без шлюза и Kafka:
//
//	go run ./checks/cmd/corecheck -addr localhost:9090
//
// По умолчанию ядро это контейнер core: рестарт идёт через docker compose,
// файлы снапшота читает контейнер snaptool. Локальное ядро проверяется с
// -compose=false и -snapshot-dir, без сценариев с рестартом. Ядро должно быть
// свежим, без Init и с пустым каталогом снапшотов; make corecheck готовит его
// сам.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"example.com/card-attrs/checks/internal/adapters/compose"
	"example.com/card-attrs/checks/internal/adapters/localfs"
	"example.com/card-attrs/checks/internal/app/protocol"
	"example.com/card-attrs/checks/internal/scenario"
	corev1 "example.com/card-attrs/proto/core/v1"
)

func main() { os.Exit(run()) }

func run() int {
	addr := flag.String("addr", "localhost:9090", "адрес gRPC ядра")
	partitions := flag.Int("partitions", 16, "PARTITIONS ядра: число файлов в версии снапшота")
	keep := flag.Int("keep", 3, "SNAPSHOT_KEEP ядра: число хранимых версий")
	withCompose := flag.Bool("compose", true, "ядро это контейнер core в docker compose: рестарт и доступ к тому снапшотов через snaptool")
	composeFiles := flag.String("compose-files", "deploy/docker-compose.yml,deploy/docker-compose.corecheck.yml", "compose-файлы окружения через запятую")
	noRestart := flag.Bool("no-restart", false, "режим без рестартов: сценарии restart_load и snapshot_corrupted пропускаются")
	snapDir := flag.String("snapshot-dir", "", "каталог снапшотов ядра на этой машине; вместо snaptool")
	only := flag.String("only", "", "имена или номера сценариев через запятую")
	stage := flag.Int("stage", 0, "этап практики: 2 (сценарии 1-8, 11, 12) или 3 (9, 10, 13, 14 и подготовка 1-4, 11); 0 все")
	consistent := flag.Duration("consistent-for", 2*time.Second, "длительность сценария consistent_read")
	list := flag.Bool("list", false, "список сценариев")
	flag.Parse()
	if *list {
		fmt.Println(strings.Join(protocol.Names(), "\n"))
		return 0
	}

	if *stage != 0 && *stage != 2 && *stage != 3 {
		fmt.Println("stage: допустимы 0, 2 и 3")
		return 2
	}

	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(64<<20), grpc.MaxCallSendMsgSize(64<<20)))
	if err != nil {
		fmt.Println("corecheck:", err)
		return 2
	}
	defer conn.Close()
	client := corev1.NewCoreClient(conn)

	cfg := protocol.Config{Client: client, Partitions: *partitions, Keep: *keep, ConsistentFor: *consistent}
	env := compose.Compose{Files: strings.Split(*composeFiles, ",")}
	if *withCompose {
		cfg.Files = env
		if !*noRestart {
			cfg.Restart = env.Restart
		}
	}

	if *snapDir != "" {
		cfg.Files = localfs.SnapshotDir(*snapDir)
	}

	// Контейнер ядра мог только что стартовать: ждём ответа на Stats до 30 секунд.
	ctx := context.Background()
	if scenario.Poll(ctx, 30*time.Second, 300*time.Millisecond, func() (bool, error) {
		cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		_, err = client.Stats(cctx, &corev1.StatsRequest{})
		return err == nil, nil
	}) != nil {
		fmt.Printf("ядро %s не ответило на Stats за 30 секунд: %v\n", *addr, err)
		return 1
	}
	if res := protocol.Run(ctx, cfg, scenario.ParseOnly(*only), *stage, os.Stdout); res.Failed > 0 {
		return 1
	}
	return 0
}
