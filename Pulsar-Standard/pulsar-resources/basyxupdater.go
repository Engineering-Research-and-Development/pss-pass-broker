package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/apache/pulsar/pulsar-function-go/pf"
	influxdb2 "github.com/influxdata/influxdb-client-go/v2"
	"github.com/influxdata/influxdb-client-go/v2/api"
	"github.com/influxdata/influxdb-client-go/v2/api/write"
)

// --- CONFIGURATION ---
// The BaSyx URL is read from userConfig.basyxUrl in function-config.yaml.
const (
	INFLUX_URL    = "http://influxdb:8086"
	INFLUX_TOKEN  = "my-super-secret-auth-token"
	INFLUX_ORG    = "pulsar"
	INFLUX_BUCKET = "pulsar-bucket"
)

var httpClient = &http.Client{
	Timeout: 20 * time.Second,
}

var influxWriteAPI api.WriteAPIBlocking

type InputMessage struct {
	SubmodelID       string          `json:"submodelId"`
	ElementsToUpdate []ElementUpdate `json:"elementsToUpdate"`
}

type ElementUpdate struct {
	IDShortPath string      `json:"idShortPath"`
	Value       interface{} `json:"value"`
}

type InfluxLogEntry struct {
	Timestamp  time.Time
	SubmodelID string
	Property   string
	Value      interface{}
	Status     string
}

func BasyxPatchFunction(ctx context.Context, input []byte) error {
	// 1. Parse Input
	var msg InputMessage
	if err := json.Unmarshal(input, &msg); err != nil {
		fmt.Printf("[ERROR] Failed to unmarshal JSON: %v\n", err)
		return nil
	}

	// 2. Validate Input
	if msg.SubmodelID == "" || len(msg.ElementsToUpdate) == 0 {
		fmt.Printf("[WARN] Invalid input: submodelId or elementsToUpdate missing\n")
		return nil
	}

	baseURL := ""
	if fc, ok := pf.FromContext(ctx); ok {
		baseURL, _ = fc.GetUserConfValue("basyxUrl").(string)
	}
	if baseURL == "" {
		return fmt.Errorf("userConfig.basyxUrl is missing in function-config.yaml")
	}
	baseURL = strings.TrimRight(baseURL, "/")

	fmt.Printf("[INFO] Processing SubmodelID: %s (%d elements)\n", msg.SubmodelID, len(msg.ElementsToUpdate))

	hasError := false
	var points []*write.Point

	// 3. Process updates
	for _, element := range msg.ElementsToUpdate {
		if element.IDShortPath == "" {
			continue
		}

		err := updateBasyxElement(baseURL, msg.SubmodelID, element)
		status := "SUCCESS"
		if err != nil {
			fmt.Printf("[ERROR] Update failed '%s': %v\n", element.IDShortPath, err)
			hasError = true
			status = "ERROR"
		} else {
			fmt.Printf("[INFO] Updated '%s'\n", element.IDShortPath)
		}

		points = append(points, influxPoint(InfluxLogEntry{
			Timestamp:  time.Now(),
			SubmodelID: msg.SubmodelID,
			Property:   element.IDShortPath,
			Value:      element.Value,
			Status:     status,
		}))
	}

	// 4. Write the history to InfluxDB: one request per message, failures are reported
	if len(points) > 0 {
		if err := influxWriteAPI.WritePoint(ctx, points...); err != nil {
			fmt.Printf("[ERROR] InfluxDB write failed: %v\n", err)
		}
	}

	if hasError {
		return fmt.Errorf("updates failed")
	}
	return nil
}

func updateBasyxElement(baseURL, submodelID string, element ElementUpdate) error {
	payload, err := json.Marshal(element.Value)
	if err != nil {
		return fmt.Errorf("marshal failed: %w", err)
	}

	// BaSyx expects the submodel id base64url-encoded in the path; producers send it as written in the AAS
	encodedID := base64.URLEncoding.EncodeToString([]byte(submodelID))
	url := fmt.Sprintf("%s/submodels/%s/submodel-elements/%s/$value", baseURL, encodedID, element.IDShortPath)
	req, err := http.NewRequest(http.MethodPatch, url, bytes.NewBuffer(payload))
	if err != nil {
		return fmt.Errorf("req create failed: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("api call failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("status %d: %s", resp.StatusCode, string(body))
	}
	return nil
}

func influxPoint(entry InfluxLogEntry) *write.Point {
	return influxdb2.NewPointWithMeasurement("aas_property_history").
		AddTag("submodelId", entry.SubmodelID).
		AddTag("idShortPath", entry.Property).
		AddTag("status", entry.Status).
		AddField("value", fmt.Sprintf("%v", entry.Value)).
		SetTime(entry.Timestamp)
}

func main() {
	fmt.Println("[INIT] Connecting to InfluxDB...")
	client := influxdb2.NewClient(INFLUX_URL, INFLUX_TOKEN)
	influxWriteAPI = client.WriteAPIBlocking(INFLUX_ORG, INFLUX_BUCKET)

	defer client.Close()

	fmt.Println("[INFO] Starting BaSyx Updater Function with InfluxDB logging...")
	pf.Start(BasyxPatchFunction)
}