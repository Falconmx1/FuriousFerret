package main

import (
	"bufio"
	"flag"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/fatih/color"
)

type Options struct {
	URL         string
	Wordlist    string
	Threads     int
	Timeout     int
	StatusCode  string
	HideSimilar bool
	Extensions  string
	Recursive   bool
}

type Result struct {
	URL        string
	StatusCode int
	Size       int
}

var client *http.Client
var green = color.New(color.FgGreen).SprintFunc()
var red = color.New(color.FgRed).SprintFunc()
var yellow = color.New(color.FgYellow).SprintFunc()
var blue = color.New(color.FgBlue).SprintFunc()

func main() {
	// Banner chingon
	color.Cyan("===========================================")
	color.Cyan("   FuriousFerret - Escarbador implacable  ")
	color.Cyan("===========================================")

	var opts Options
	flag.StringVar(&opts.URL, "u", "", "URL objetivo (ej. http://ejemplo.com)")
	flag.StringVar(&opts.Wordlist, "w", "", "Ruta al diccionario")
	flag.IntVar(&opts.Threads, "t", 20, "Número de hilos (gorutinas)")
	flag.IntVar(&opts.Timeout, "timeout", 10, "Timeout en segundos")
	flag.StringVar(&opts.StatusCode, "s", "200,204,301,302,307,401,403", "Códigos de estado que te interesan")
	flag.BoolVar(&opts.HideSimilar, "hide-similar", false, "Intenta esconder respuestas con el mismo tamaño")
	flag.StringVar(&opts.Extensions, "x", "php,asp,aspx,jsp,html,txt,bak,old", "Extensiones a probar (separadas por coma)")
	flag.BoolVar(&opts.Recursive, "r", false, "Escaneo recursivo (PRONTO: aún no implementado)")

	flag.Parse()

	if opts.URL == "" || opts.Wordlist == "" {
		color.Red("[-] Uso: ./FuriousFerret -u http://ejemplo.com -w wordlists/common.txt")
		flag.PrintDefaults()
		os.Exit(1)
	}

	// Preparar el cliente HTTP
	client = &http.Client{
		Timeout: time.Duration(opts.Timeout) * time.Second,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse // No seguir redirecciones automáticamente
		},
	}

	// Parsear códigos de estado de interés
	validStatusCodes := make(map[int]bool)
	for _, codeStr := range strings.Split(opts.StatusCode, ",") {
		var code int
		fmt.Sscanf(codeStr, "%d", &code)
		validStatusCodes[code] = true
	}

	// Cargar wordlist
	words, err := loadWordlist(opts.Wordlist)
	if err != nil {
		color.Red("[-] Error cargando wordlist: %v", err)
		os.Exit(1)
	}
	color.Green("[+] Wordlist cargada: %d palabras", len(words))

	// Preparar extensiones
	extensions := strings.Split(opts.Extensions, ",")

	// Hacer que la URL base termine con '/'
	baseURL := opts.URL
	if !strings.HasSuffix(baseURL, "/") {
		baseURL += "/"
	}

	// Canales y WaitGroup
	jobs := make(chan string, opts.Threads*2)
	results := make(chan Result, 100)
	var wg sync.WaitGroup
	var resultsWg sync.WaitGroup

	// Mapa para evitar duplicados y tamaños
	seen := struct {
		sync.RWMutex
		m map[string]bool
	}{m: make(map[string]bool)}

	similarSizes := make(map[int]int) // Mapa simple para contar tamaños repetidos (modo hide-similar básico)

	// Iniciar workers (hilos)
	for i := 0; i < opts.Threads; i++ {
		wg.Add(1)
		go worker(jobs, results, &wg, baseURL, validStatusCodes, extensions, &seen)
	}

	// Iniciar recolector de resultados
	resultsWg.Add(1)
	go func() {
		defer resultsWg.Done()
		for res := range results {
			if opts.HideSimilar {
				// Lógica simple: si el tamaño ya apareció más de 3 veces, probablemente es basura
				similarSizes[res.Size]++
				if similarSizes[res.Size] > 5 {
					continue
				}
			}
			statusColor := color.New(color.FgHiWhite).SprintFunc()
			switch {
			case res.StatusCode >= 200 && res.StatusCode < 300:
				statusColor = green
			case res.StatusCode >= 300 && res.StatusCode < 400:
				statusColor = yellow
			case res.StatusCode >= 400:
				statusColor = red
			}
			fmt.Printf("[%s] %s (Tamaño: %d)\n", statusColor(res.StatusCode), res.URL, res.Size)
		}
	}()

	// Alimentar el canal de trabajos
	go func() {
		for _, word := range words {
			jobs <- word
		}
		close(jobs)
	}()

	// Esperar a que terminen los workers
	wg.Wait()
	close(results)
	resultsWg.Wait()

	color.Cyan("[+] Escaneo completado, carnal.")
}

func loadWordlist(path string) ([]string, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	var words []string
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		word := strings.TrimSpace(scanner.Text())
		if word != "" {
			words = append(words, word)
		}
	}
	return words, scanner.Err()
}

func worker(jobs <-chan string, results chan<- Result, wg *sync.WaitGroup, baseURL string, validStatusCodes map[int]bool, extensions []string, seen *struct {
	sync.RWMutex
	m map[string]bool
}) {
	defer wg.Done()
	for word := range jobs {
		// Escapar el word para la URL
		word = url.PathEscape(word)

		// Probar el directorio base
		fullURL := baseURL + word
		testURL(fullURL, results, validStatusCodes, seen)

		// Probar con extensiones
		for _, ext := range extensions {
			ext = strings.TrimSpace(ext)
			if ext == "" {
				continue
			}
			fileURL := baseURL + word + "." + ext
			testURL(fileURL, results, validStatusCodes, seen)
		}
	}
}

func testURL(fullURL string, results chan<- Result, validStatusCodes map[int]bool, seen *struct {
	sync.RWMutex
	m map[string]bool
}) {
	// Evitar duplicados (carreras de concurrencia)
	seen.Lock()
	if seen.m[fullURL] {
		seen.Unlock()
		return
	}
	seen.m[fullURL] = true
	seen.Unlock()

	req, err := http.NewRequest("GET", fullURL, nil)
	if err != nil {
		return
	}
	// User-Agent amigable
	req.Header.Set("User-Agent", "FuriousFerret/1.0 (Escarbador Web)")

	resp, err := client.Do(req)
	if err != nil {
		// Error de conexión (no existe el host, etc) lo ignoramos
		return
	}
	defer resp.Body.Close()

	// Revisar si el código nos interesa
	if validStatusCodes[resp.StatusCode] {
		// Leer un poco del body para calcular tamaño
		// Nota: io.ReadAll puede ser pesado, pero lo limitamos
		// Versión simplificada: usamos ContentLength si existe
		size := int(resp.ContentLength)
		if size == -1 {
			// Si no hay Content-Length, leemos hasta 1KB para calcular
			buf := make([]byte, 1024)
			n, _ := resp.Body.Read(buf)
			size = n
		}

		results <- Result{
			URL:        fullURL,
			StatusCode: resp.StatusCode,
			Size:       size,
		}
	}
}
