// Команда check это проверяющий скрипт по контракту, раздел 6. Здесь только
// флаги и сборка, сценарии лежат в checks/internal/app/contract. Флаг
// -bootstrap создаёт файл бутстрапа и завершает работу.
package main

import (
	"context"
	"flag"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	"example.com/card-attrs/checks/internal/adapters/compose"
	"example.com/card-attrs/checks/internal/adapters/httpsvc"
	"example.com/card-attrs/checks/internal/adapters/k6"
	"example.com/card-attrs/checks/internal/adapters/kafka"
	"example.com/card-attrs/checks/internal/adapters/localfs"
	"example.com/card-attrs/checks/internal/app/contract"
	"example.com/card-attrs/checks/internal/scenario"
	"example.com/card-attrs/internal/dataset"
)

func main() {
	os.Exit(run())
}

func run() int {
	app := flag.String("app", "http://localhost:8080", "адрес сервиса")
	brokers := flag.String("kafka", "localhost:9092", "брокер Kafka снаружи compose")
	optional := flag.Bool("optional", false, "факультативные сценарии 19-25")
	withCompose := flag.Bool("compose", false, "сценарии 18, 23 и 25 с остановкой контейнеров и доступом к тому снапшотов")
	composeFile := flag.String("compose-file", "deploy/docker-compose.yml", "compose-файл окружения: лог контейнера, остановка и запуск, snaptool")
	chaos := flag.Bool("chaos", false, "сценарии 26 и 27 с fault injection через Toxiproxy (overlay deploy/docker-compose.chaos.yml)")
	chaosFile := flag.String("chaos-compose-file", "deploy/docker-compose.chaos.yml", "overlay compose с Toxiproxy, добавляется к -compose-file при -chaos")
	toxiURL := flag.String("toxiproxy", "http://localhost:8474", "HTTP API Toxiproxy для сценариев 26 и 27")
	k6Script := flag.String("k6-script", "scripts/load.js", "сценарий k6 для сценария 21; пустая строка отключает k6, тогда внутренний цикл")
	only := flag.String("only", "", "имена или номера сценариев через запятую")
	variantID := flag.Int("variant", 1, "вариант кейса из api/variants.json: batch_max, PARTITIONS, SNAPSHOT_KEEP, ключ с переопределением")
	variantsFile := flag.String("variants", "api/variants.json", "файл вариантов кейса")
	stage := flag.Int("stage", 0, "этап практики: 2 синхронный путь (сценарии 1-12, 19-21), 3 асинхронный (1, 11, 13-18, 22-25); 0 все")
	bootstrap := flag.String("bootstrap", "", "создать файл бутстрапа на 1000 карточек по указанному пути и выйти")
	noClean := flag.Bool("no-clean-check", false, "не проверять чистоту окружения; для отладки одного сценария на уже использованном окружении")
	flag.Parse()

	if *bootstrap != "" {
		if err := localfs.WriteFile(*bootstrap, dataset.Bootstrap()); err != nil {
			fmt.Println("bootstrap:", err)
			return 2
		}
		fmt.Printf("bootstrap: %s, %d строк\n", *bootstrap, dataset.Rows)
		return 0
	}

	if *stage != 0 && *stage != 2 && *stage != 3 {
		fmt.Println("stage: допустимы 0, 2 и 3")
		return 2
	}

	v, err := localfs.LoadVariant(*variantsFile, *variantID)
	if err != nil {
		fmt.Println("variant:", err)
		return 2
	}

	// Сжатие отключено: скрипт не отправляет Accept-Encoding (контракт, раздел 2)
	hc := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{DisableCompression: true, MaxIdleConnsPerHost: 64}}
	base := strings.TrimRight(*app, "/")
	env := compose.Compose{Files: []string{*composeFile}}
	if *chaos {
		env.Files = append(env.Files, *chaosFile)
	}
	e := &contract.Env{
		Svc:        httpsvc.New(base, hc),
		Broker:     kafka.New(*brokers),
		Containers: env,
		Snapshots:  env,
		Faults:     &httpsvc.Toxiproxy{URL: *toxiURL, HTTP: hc},
		Load:       k6.Runner{ScriptPath: *k6Script, App: base},
		Variant:    v,
		Stage:      *stage,
		Out:        os.Stdout,
	}
	return contract.Run(context.Background(), e, contract.Options{
		Only: scenario.ParseOnly(*only), Optional: *optional, Compose: *withCompose, Chaos: *chaos, NoCleanCheck: *noClean,
	})
}
