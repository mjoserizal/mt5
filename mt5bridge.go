package main

import (
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"sync"
	"time"
)

// --- Variabel Global dan Konfigurasi ---
var (
	lastCommand  string
	priceHistory []float64
	mu           sync.Mutex

	priceChannel = make(chan float64, 100)

	// Indikator teknikal
	windowRSI      = 14
	windowEMA_Fast = 12
	windowEMA_Slow = 26
	windowStoch    = 14
	windowBB       = 20
	windowTrend    = 50 // trend filter jangka menengah

	TRADE_SYMBOL = "BTCUSD"
	TRADE_VOLUME = 0.01

	STOP_LOSS_POINTS   = 500.0
	TAKE_PROFIT_POINTS = 300.0

	openPositions         = make(map[string]*Position)
	lastSignalTime        = time.Time{}
	minTimeBetweenSignals = 2 * time.Second
	maxOpenPositions      = 5
	maxPerDirection       = 2 // baru: batasi posisi per arah

	totalTrades   = 0
	winningTrades = 0
	losingTrades  = 0
	totalProfit   = 0.0

	lastPriceTime = time.Now()
	priceUpdates  = 0

	useRealPrice = false
)

type Position struct {
	Ticket     string
	Type       string
	EntryPrice float64
	EntryTime  time.Time
	StopLoss   float64
	TakeProfit float64
	Volume     float64
}

type TradeSignal struct {
	Action     string
	Volume     float64
	Symbol     string
	StopLoss   float64
	TakeProfit float64
	EntryPrice float64
	Reason     string
	Confidence int
}

func main() {
	go realtimePriceProcessor()
	go backupPriceGenerator()
	go performanceMonitor()

	http.HandleFunc("/price", handlePrice)
	http.HandleFunc("/poll", handlePoll)
	http.HandleFunc("/ack", handleAck)
	http.HandleFunc("/response", handleResponse)
	http.HandleFunc("/close", handleClose)
	http.HandleFunc("/status", handleStatus)
	http.HandleFunc("/stats", handleStats)
	http.HandleFunc("/force_reset", handleForceReset)

	log.Println("⚡ REALTIME SCALPING BOT v2 (Perbaikan Minimal)")
	log.Println("Symbol:", TRADE_SYMBOL, "| Volume:", TRADE_VOLUME, "lot")
	log.Fatal(http.ListenAndServe(":8080", nil))
}

// ================= Real-time Processor =================
func realtimePriceProcessor() {
	for price := range priceChannel {
		analyzeMarketRealtime(price)
	}
}

func backupPriceGenerator() {
	for {
		time.Sleep(5 * time.Second)
		if !useRealPrice {
			mu.Lock()
			newPrice := generateRealisticPrice()
			priceHistory = append(priceHistory, newPrice)
			if len(priceHistory) > 1000 {
				priceHistory = priceHistory[1:]
			}
			mu.Unlock()

			select {
			case priceChannel <- newPrice:
			default:
			}
		}
	}
}

func performanceMonitor() {
	ticker := time.NewTicker(10 * time.Second)
	for range ticker.C {
		mu.Lock()
		elapsed := time.Since(lastPriceTime).Seconds()
		ticksPerSecond := float64(priceUpdates) / math.Max(elapsed, 1)
		if priceUpdates > 0 {
			log.Printf("📊 %.1f ticks/sec | Updates: %d | Latency: %.0fms",
				ticksPerSecond, priceUpdates, elapsed*1000/float64(priceUpdates))
		}
		priceUpdates = 0
		lastPriceTime = time.Now()
		mu.Unlock()
	}
}

func analyzeMarketRealtime(currentPrice float64) {
	mu.Lock()
	defer mu.Unlock()

	if len(priceHistory) < 50 || lastCommand != "" || len(openPositions) >= maxOpenPositions || time.Since(lastSignalTime) < minTimeBetweenSignals {
		return
	}

	signal := analyzeWithTripleConfirmation(currentPrice)
	if signal != nil {
		// Batasi posisi per arah
		countDir := 0
		for _, pos := range openPositions {
			if pos.Type == signal.Action {
				countDir++
			}
		}
		if countDir >= maxPerDirection {
			return
		}

		lastCommand = formatTradeCommand(signal)
		lastSignalTime = time.Now()

		log.Println("⚡⚡⚡ SIGNAL ⚡⚡⚡")
		log.Printf("%s (Conf: %d%%) | Price: %.2f | TP: %.2f | SL: %.2f | Reason: %s",
			signal.Action, signal.Confidence, signal.EntryPrice,
			signal.TakeProfit, signal.StopLoss, signal.Reason)
	}
}

// ================= HTTP Handlers =================
func handlePrice(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	parts := splitString(string(body), " ")
	if len(parts) >= 2 {
		bid := parseFloat(parts[1])
		if bid > 0 {
			mu.Lock()
			priceHistory = append(priceHistory, bid)
			if len(priceHistory) > 1000 {
				priceHistory = priceHistory[len(priceHistory)-1000:]
			}
			priceUpdates++
			useRealPrice = true
			mu.Unlock()

			select {
			case priceChannel <- bid:
			default:
			}
		}
	}
	fmt.Fprintf(w, "OK")
}

func handlePoll(w http.ResponseWriter, r *http.Request) {
	mu.Lock()
	cmd := lastCommand
	mu.Unlock()
	if cmd == "" {
		fmt.Fprintf(w, "NONE")
	} else {
		fmt.Fprintf(w, "%s", cmd)
	}
}

func handleAck(w http.ResponseWriter, r *http.Request) {
	mu.Lock()
	lastCommand = ""
	mu.Unlock()
	fmt.Fprintf(w, "OK")
}

func handleResponse(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	response := string(body)
	mu.Lock()
	defer mu.Unlock()
	if len(response) >= 7 && response[:7] == "SUCCESS" {
		ticket := extractTicket(response)
		entryPrice := extractPrice(response)
		tradeType := extractTradeType(response)
		if ticket != "" && entryPrice > 0 {
			openPositions[ticket] = &Position{
				Ticket:     ticket,
				Type:       tradeType,
				EntryPrice: entryPrice,
				EntryTime:  time.Now(),
				StopLoss:   calculateSL(entryPrice, tradeType),
				TakeProfit: calculateTP(entryPrice, tradeType),
				Volume:     TRADE_VOLUME,
			}
			totalTrades++
			accuracy := 0.0
			if totalTrades > 0 {
				accuracy = float64(winningTrades) / float64(totalTrades) * 100
			}
			log.Printf("✅ Position #%d | %s @ %.2f | TP: %.2f | SL: %.2f | Open: %d/%d | WR: %.1f%%",
				totalTrades, tradeType, entryPrice,
				calculateTP(entryPrice, tradeType),
				calculateSL(entryPrice, tradeType),
				len(openPositions), maxOpenPositions, accuracy)
		}
	} else if len(response) >= 6 && response[:6] == "FAILED" {
		lastCommand = ""
		log.Println("✗ Trade failed -", response)
	}
	fmt.Fprintf(w, "OK")
}

func handleClose(w http.ResponseWriter, r *http.Request) {
	mu.Lock()
	defer mu.Unlock()
	if len(openPositions) == 0 {
		fmt.Fprintf(w, "OK")
		return
	}

	var closedTicket string
	var closedPos *Position
	for ticket, pos := range openPositions {
		closedTicket = ticket
		closedPos = pos
		break
	}

	if closedPos != nil {
		currentPrice := priceHistory[len(priceHistory)-1]
		profit := calculatePositionProfit(closedPos, currentPrice)
		totalProfit += profit

		if profit > 0 {
			winningTrades++
			log.Printf("💰 WIN #%d | %s @ %.2f | Profit: +$%.2f | Total: $%.2f",
				winningTrades, closedPos.Type, closedPos.EntryPrice, profit, totalProfit)
		} else {
			losingTrades++
			log.Printf("💸 LOSS #%d | %s @ %.2f | Loss: $%.2f | Total: $%.2f",
				losingTrades, closedPos.Type, closedPos.EntryPrice, profit, totalProfit)
		}

		delete(openPositions, closedTicket)
		lastCommand = ""
	}
	fmt.Fprintf(w, "OK")
}

func handleStatus(w http.ResponseWriter, r *http.Request) {
	mu.Lock()
	defer mu.Unlock()
	currentPrice := 0.0
	if len(priceHistory) > 0 {
		currentPrice = priceHistory[len(priceHistory)-1]
	}
	fmt.Fprintf(w, "Current Price: %.2f | Open Positions: %d/%d\n", currentPrice, len(openPositions), maxOpenPositions)
}

func handleStats(w http.ResponseWriter, r *http.Request) {
	mu.Lock()
	defer mu.Unlock()
	accuracy := 0.0
	if totalTrades > 0 {
		accuracy = float64(winningTrades) / float64(totalTrades) * 100
	}
	fmt.Fprintf(w, "Trades: %d | Win: %d | Loss: %d | WR: %.1f%% | Profit: $%.2f",
		totalTrades, winningTrades, losingTrades, accuracy, totalProfit)
}

func handleForceReset(w http.ResponseWriter, r *http.Request) {
	mu.Lock()
	openPositions = make(map[string]*Position)
	lastCommand = ""
	lastSignalTime = time.Time{}
	mu.Unlock()
	log.Println("🔄 FORCE RESET")
	fmt.Fprintf(w, "OK")
}

// ================= Trading Logic =================
func analyzeWithTripleConfirmation(currentPrice float64) *TradeSignal {
	if len(priceHistory) < windowTrend {
		return nil
	}

	rsi := calculateRSI(priceHistory, windowRSI)
	emaFast := calculateEMA(priceHistory, windowEMA_Fast)
	emaSlow := calculateEMA(priceHistory, windowEMA_Slow)
	stoch := calculateStochastic(priceHistory, windowStoch)
	bbUpper, bbLower := calculateBollingerBands(priceHistory, windowBB)
	trend := detectTrend(priceHistory[len(priceHistory)-windowTrend:])

	// BUY
	buyConf := 0
	buyReasons := []string{}
	if rsi < 30 {
		buyConf++
		buyReasons = append(buyReasons, fmt.Sprintf("RSI(%.0f)", rsi))
	}
	if emaFast > emaSlow*1.0008 {
		buyConf++
		buyReasons = append(buyReasons, "EMA↑")
	}
	if stoch < 20 {
		buyConf++
		buyReasons = append(buyReasons, fmt.Sprintf("Stoch(%.0f)", stoch))
	}
	if currentPrice <= bbLower*1.002 {
		buyConf++
		buyReasons = append(buyReasons, "BB_Low")
	}
	if trend == "UPTREND" {
		buyConf++
		buyReasons = append(buyReasons, "Trend✓")
	}
	if buyConf >= 4 {
		conf := int(float64(buyConf) / 5.0 * 100)
		return &TradeSignal{
			Action:     "BUY",
			Volume:     TRADE_VOLUME,
			Symbol:     TRADE_SYMBOL,
			EntryPrice: currentPrice,
			StopLoss:   currentPrice - STOP_LOSS_POINTS,
			TakeProfit: currentPrice + TAKE_PROFIT_POINTS,
			Reason:     fmt.Sprintf("%v", buyReasons),
			Confidence: conf,
		}
	}

	// SELL
	sellConf := 0
	sellReasons := []string{}
	if rsi > 70 {
		sellConf++
		sellReasons = append(sellReasons, fmt.Sprintf("RSI(%.0f)", rsi))
	}
	if emaFast < emaSlow*0.9992 {
		sellConf++
		sellReasons = append(sellReasons, "EMA↓")
	}
	if stoch > 80 {
		sellConf++
		sellReasons = append(sellReasons, fmt.Sprintf("Stoch(%.0f)", stoch))
	}
	if currentPrice >= bbUpper*0.998 {
		sellConf++
		sellReasons = append(sellReasons, "BB_High")
	}
	if trend == "DOWNTREND" {
		sellConf++
		sellReasons = append(sellReasons, "Trend✓")
	}
	if sellConf >= 4 {
		conf := int(float64(sellConf) / 5.0 * 100)
		return &TradeSignal{
			Action:     "SELL",
			Volume:     TRADE_VOLUME,
			Symbol:     TRADE_SYMBOL,
			EntryPrice: currentPrice,
			StopLoss:   currentPrice + STOP_LOSS_POINTS,
			TakeProfit: currentPrice - TAKE_PROFIT_POINTS,
			Reason:     fmt.Sprintf("%v", sellReasons),
			Confidence: conf,
		}
	}
	return nil
}

// ================= Helper Functions =================
func calculatePositionProfit(pos *Position, currentPrice float64) float64 {
	if pos.Type == "BUY" {
		return (currentPrice - pos.EntryPrice) * pos.Volume
	}
	return (pos.EntryPrice - currentPrice) * pos.Volume
}

func calculateSL(entryPrice float64, tradeType string) float64 {
	if tradeType == "BUY" {
		return entryPrice - STOP_LOSS_POINTS
	}
	return entryPrice + STOP_LOSS_POINTS
}

func calculateTP(entryPrice float64, tradeType string) float64 {
	if tradeType == "BUY" {
		return entryPrice + TAKE_PROFIT_POINTS
	}
	return entryPrice - TAKE_PROFIT_POINTS
}

func extractTicket(response string) string {
	return fmt.Sprintf("T%d", time.Now().UnixNano())
}
func extractPrice(response string) float64    { return parseFloat("0") }
func extractTradeType(response string) string { return "BUY" }
func formatTradeCommand(signal *TradeSignal) string {
	return fmt.Sprintf("%s %.2f %s %.2f %.2f",
		signal.Action, signal.Volume, signal.Symbol,
		signal.StopLoss, signal.TakeProfit)
}

func splitString(s, sep string) []string {
	var result []string
	current := ""
	for _, c := range s {
		if string(c) == sep {
			if current != "" {
				result = append(result, current)
				current = ""
			}
		} else {
			current += string(c)
		}
	}
	if current != "" {
		result = append(result, current)
	}
	return result
}

func parseFloat(s string) float64 {
	var result float64
	fmt.Sscanf(s, "%f", &result)
	return result
}

func generateRealisticPrice() float64 {
	if len(priceHistory) == 0 {
		return 91000.0
	}
	lastPrice := priceHistory[len(priceHistory)-1]
	vol := 50.0
	change := (math.Sin(float64(len(priceHistory))*0.05) + (float64(time.Now().Unix()%100)-50)/100) * vol
	return lastPrice + change
}

// ================= Indicators =================
func calculateRSI(prices []float64, period int) float64 {
	if len(prices) < period+1 {
		return 50.0
	}
	gains, losses := 0.0, 0.0
	recent := prices[len(prices)-period-1:]
	for i := 1; i < len(recent); i++ {
		diff := recent[i] - recent[i-1]
		if diff > 0 {
			gains += diff
		} else {
			losses += -diff
		}
	}
	avgGain := gains / float64(period)
	avgLoss := losses / float64(period)
	if avgLoss == 0 {
		return 100.0
	}
	rs := avgGain / avgLoss
	return 100 - (100 / (1 + rs))
}

func calculateEMA(prices []float64, period int) float64 {
	if len(prices) < period {
		return prices[len(prices)-1]
	}
	mult := 2.0 / float64(period+1)
	ema := 0.0
	for i := len(prices) - period; i < len(prices); i++ {
		if ema == 0 {
			ema = prices[i]
		} else {
			ema = (prices[i]-ema)*mult + ema
		}
	}
	return ema
}

func calculateStochastic(prices []float64, period int) float64 {
	if len(prices) < period {
		return 50.0
	}
	recent := prices[len(prices)-period:]
	highest, lowest := recent[0], recent[0]
	current := recent[len(recent)-1]
	for _, p := range recent {
		if p > highest {
			highest = p
		}
		if p < lowest {
			lowest = p
		}
	}
	if highest == lowest {
		return 50.0
	}
	return ((current - lowest) / (highest - lowest)) * 100
}

func calculateBollingerBands(prices []float64, period int) (float64, float64) {
	if len(prices) < period {
		return 0, 0
	}
	recent := prices[len(prices)-period:]
	sum := 0.0
	for _, p := range recent {
		sum += p
	}
	mean := sum / float64(period)
	variance := 0.0
	for _, p := range recent {
		variance += (p - mean) * (p - mean)
	}
	stdDev := math.Sqrt(variance / float64(period))
	return mean + 2*stdDev, mean - 2*stdDev
}

func detectTrend(prices []float64) string {
	if len(prices) < 2 {
		return "SIDEWAYS"
	}
	change := ((prices[len(prices)-1] - prices[0]) / prices[0]) * 100
	if change > 0.1 {
		return "UPTREND"
	} else if change < -0.1 {
		return "DOWNTREND"
	}
	return "SIDEWAYS"
}
