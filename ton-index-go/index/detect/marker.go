package detect

/*
#cgo CPPFLAGS: -I${SRCDIR}/../../../ton-index-worker/ton-marker/src
#cgo LDFLAGS: -L${SRCDIR}/../../../build/ton-index-worker/ton-marker -lton-marker-core -lton-marker -Wl,-rpath,${SRCDIR}/../../../build/ton-index-worker/ton-marker

#include "wrapper.h"
#include <stdlib.h>
*/
import "C"
import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strings"
	"unsafe"

	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
)

const (
	maxMarkerBOCRequests    = 2000
	maxMarkerOpcodeRequests = 1000
	maxMarkerEncodedBOCSize = 2 * 1024 * 1024
	maxMarkerBatchBOCSize   = 16 * 1024 * 1024
)

// check if library is loaded and initialized
var isLibraryInitialized bool

// just a simple check
func init() {
	fmt.Println("initializing ton-marker library...")
	result := C.ton_marker_decode_opcode(C.uint(0))
	if result != nil {
		isLibraryInitialized = true
		C.ton_marker_free_string(result)
		fmt.Println("ton-marker library initialized successfully")
	} else {
		fmt.Println("warning: ton-marker library initialization failed")
	}
}

// batch request to a c++ library
func MarkerRequest(opcodesList []uint32, bocBase64List []string) ([]string, []string, error) {
	if !isLibraryInitialized {
		return nil, nil, errors.New("ton-marker library is not initialized")
	}
	if len(opcodesList) > maxMarkerOpcodeRequests {
		return nil, nil, fmt.Errorf("ton-marker batch exceeds %d opcodes", maxMarkerOpcodeRequests)
	}
	if len(bocBase64List) > maxMarkerBOCRequests {
		return nil, nil, fmt.Errorf("ton-marker batch exceeds %d BOCs", maxMarkerBOCRequests)
	}
	totalBOCSize := 0
	for _, boc := range bocBase64List {
		if len(boc) > maxMarkerEncodedBOCSize {
			return nil, nil, fmt.Errorf("ton-marker BOC exceeds %d bytes", maxMarkerEncodedBOCSize)
		}
		if len(boc) > maxMarkerBatchBOCSize-totalBOCSize {
			return nil, nil, fmt.Errorf("ton-marker batch BOCs exceed %d bytes", maxMarkerBatchBOCSize)
		}
		totalBOCSize += len(boc)
	}
	// allocate memory for opcodes array
	var opcodesPtr unsafe.Pointer
	if len(opcodesList) > 0 {
		opcodesPtr = C.malloc(C.size_t(len(opcodesList) * int(unsafe.Sizeof(C.uint(0)))))
		if opcodesPtr == nil {
			return nil, nil, errors.New("failed to allocate memory for opcodes")
		}
		defer C.free(opcodesPtr)

		// copy opcodes
		opcodesSlice := unsafe.Slice((*C.uint)(opcodesPtr), len(opcodesList))
		for i, op := range opcodesList {
			opcodesSlice[i] = C.uint(op)
		}
	}

	// allocate memory for boc strings and create array of pointers
	bocStrPtrs := make([]*C.char, len(bocBase64List))
	var bocListPtr unsafe.Pointer
	if len(bocBase64List) > 0 {
		bocListPtr = C.malloc(C.size_t(len(bocBase64List) * int(unsafe.Sizeof(uintptr(0)))))
		if bocListPtr == nil {
			return nil, nil, errors.New("failed to allocate memory for boc list")
		}
		defer C.free(bocListPtr)
	}

	// convert strings and set up pointers
	if len(bocBase64List) > 0 {
		bocPtrSlice := unsafe.Slice((**C.char)(bocListPtr), len(bocBase64List))
		for i, boc := range bocBase64List {
			bocStrPtrs[i] = C.CString(boc)
			bocPtrSlice[i] = bocStrPtrs[i]
		}
	}
	// run cleanup of strings after return
	defer func() {
		for _, ptr := range bocStrPtrs {
			C.free(unsafe.Pointer(ptr))
		}
	}()

	// create batch request
	request := C.struct_TonMarkerBatchRequest{
		opcodes:         (*C.uint)(opcodesPtr),
		opcode_count:    C.int(len(opcodesList)),
		boc_base64_list: (**C.char)(bocListPtr),
		boc_count:       C.int(len(bocBase64List)),
	}

	// call batch function
	response := C.ton_marker_process_batch(&request)
	if response == nil {
		return nil, nil, errors.New("ton_marker_process_batch failed or returned nil")
	}

	defer func() {
		if response != nil {
			C.ton_marker_free_batch_response(response)
		}
	}()

	// get opcode results
	var opcodeResults []string = make([]string, 0)
	if response.opcode_count > 0 && response.opcode_results != nil {
		results := unsafe.Slice(response.opcode_results, response.opcode_count)
		for _, res := range results {
			if res != nil {
				opcodeResults = append(opcodeResults, C.GoString(res))
			} else {
				opcodeResults = append(opcodeResults, "")
			}
		}
	}

	// get boc results
	var bocResults []string = make([]string, 0)
	if response.boc_count > 0 && response.boc_results != nil {
		results := unsafe.Slice(response.boc_results, response.boc_count)
		for _, res := range results {
			if res != nil {
				bocResults = append(bocResults, C.GoString(res))
			} else {
				bocResults = append(bocResults, "")
			}
		}
	}

	return opcodeResults, bocResults, nil
}

type messagesRefs struct {
	opcodeRefs map[uint32][]*(*string)          // key: opcode, value: list of pointers to string pointers
	bodyRefs   map[string][]*(*json.RawMessage) // key: body, value: list of pointers where to write decoded body
}

func MarkMessagesByPtr(messages []*models.Message) error {
	refs := &messagesRefs{
		opcodeRefs: make(map[uint32][]*(*string)),
		bodyRefs:   make(map[string][]*(*json.RawMessage)),
	}
	for i := range messages {
		collectSingleMessageRefs(messages[i], refs)
	}

	// A merged page can exceed one native batch even after deduplication.
	opcodes, bodies := refs.inputs()
	for len(opcodes) > 0 || len(bodies) > 0 {
		opCount := min(len(opcodes), maxMarkerOpcodeRequests)
		bodyCount, size := 0, 0
		for bodyCount < min(len(bodies), maxMarkerBOCRequests) {
			if bodyCount > 0 && len(bodies[bodyCount]) > maxMarkerBatchBOCSize-size {
				break
			}
			size += len(bodies[bodyCount])
			bodyCount++
		}
		if err := markBatch(refs, opcodes[:opCount], bodies[:bodyCount]); err != nil {
			return err
		}
		opcodes, bodies = opcodes[opCount:], bodies[bodyCount:]
	}
	return nil
}

func MarkMessages(messages []models.Message) error {
	refs := collectMessagesRefs(messages)
	return markWithRefs(refs)
}

func MarkJettonTransfers(transfers []models.JettonTransfer) error {
	refs := collectJettonTransfersRefs(transfers)
	return markWithRefs(refs)
}

func MarkJettonBurns(burns []models.JettonBurn) error {
	refs := collectJettonBurnsRefs(burns)
	return markWithRefs(refs)
}

func MarkNFTTransfers(transfers []models.NFTTransfer) error {
	refs := collectNFTTransfersRefs(transfers)
	return markWithRefs(refs)
}

func collectMessagesRefs(messages []models.Message) *messagesRefs {
	refs := &messagesRefs{
		opcodeRefs: make(map[uint32][]*(*string)),
		bodyRefs:   make(map[string][]*(*json.RawMessage)),
	}
	for i := range messages {
		collectSingleMessageRefs(&messages[i], refs)
	}
	return refs
}

func collectJettonTransfersRefs(transfers []models.JettonTransfer) *messagesRefs {
	refs := &messagesRefs{
		opcodeRefs: make(map[uint32][]*(*string)),
		bodyRefs:   make(map[string][]*(*json.RawMessage)),
	}
	for i := range transfers {
		transfer := &transfers[i]
		if transfer.CustomPayload != nil && transfer.DecodedCustomPayload == nil { // skip if already decoded
			customPayload := transfer.CustomPayload.String()
			refs.bodyRefs[customPayload] = append(refs.bodyRefs[customPayload], &transfer.DecodedCustomPayload)
		}
		if transfer.ForwardPayload != nil && transfer.DecodedForwardPayload == nil {
			forwardPayload := transfer.ForwardPayload.String()
			refs.bodyRefs[forwardPayload] = append(refs.bodyRefs[forwardPayload], &transfer.DecodedForwardPayload)
		}
	}
	return refs
}

func collectJettonBurnsRefs(burns []models.JettonBurn) *messagesRefs {
	refs := &messagesRefs{
		opcodeRefs: make(map[uint32][]*(*string)),
		bodyRefs:   make(map[string][]*(*json.RawMessage)),
	}
	for i := range burns {
		burn := &burns[i]
		customPayload := burn.CustomPayload
		if customPayload != nil && burn.DecodedCustomPayload == nil {
			refs.bodyRefs[customPayload.String()] = append(refs.bodyRefs[customPayload.String()], &burn.DecodedCustomPayload)
		}
	}
	return refs
}

func collectNFTTransfersRefs(transfers []models.NFTTransfer) *messagesRefs {
	refs := &messagesRefs{
		opcodeRefs: make(map[uint32][]*(*string)),
		bodyRefs:   make(map[string][]*(*json.RawMessage)),
	}
	for i := range transfers {
		transfer := &transfers[i]
		customPayload := transfer.CustomPayload
		if customPayload != nil && transfer.DecodedCustomPayload == nil {
			refs.bodyRefs[customPayload.String()] = append(refs.bodyRefs[customPayload.String()], &transfer.DecodedCustomPayload)
		}
		forwardPayload := transfer.ForwardPayload
		if forwardPayload != nil && transfer.DecodedForwardPayload == nil {
			refs.bodyRefs[forwardPayload.String()] = append(refs.bodyRefs[forwardPayload.String()], &transfer.DecodedForwardPayload)
		}
	}
	return refs
}

func collectSingleMessageRefs(msg *models.Message, refs *messagesRefs) {
	if msg == nil {
		return
	}
	// collect opcodes
	if msg.Opcode != nil {
		refs.opcodeRefs[uint32(*msg.Opcode)] = append(refs.opcodeRefs[uint32(*msg.Opcode)], &msg.DecodedOpcode)
	}
	// collect message bodies
	if msg.MessageContent != nil && msg.MessageContent.Body != nil && msg.MessageContent.Decoded == nil {
		refs.bodyRefs[msg.MessageContent.Body.String()] = append(refs.bodyRefs[msg.MessageContent.Body.String()], &msg.MessageContent.Decoded)
	}
}

func (refs *messagesRefs) inputs() ([]uint32, []string) {
	opcodes := make([]uint32, 0, len(refs.opcodeRefs))
	for opcode := range refs.opcodeRefs {
		opcodes = append(opcodes, opcode)
	}

	bodies := make([]string, 0, len(refs.bodyRefs))
	for body := range refs.bodyRefs {
		bodies = append(bodies, body)
	}

	return opcodes, bodies
}

func markWithRefs(refs *messagesRefs) error {
	opcodes, bodies := refs.inputs()
	if len(opcodes) == 0 && len(bodies) == 0 {
		return nil
	}
	return markBatch(refs, opcodes, bodies)
}

func markBatch(refs *messagesRefs, opcodes []uint32, bodies []string) error {
	decodedOpcodes, decodedBodies, err := MarkerRequest(opcodes, bodies)
	if err != nil {
		return err
	}

	// fill in opcode results
	for i, opcode := range opcodes {
		if decodedValue := decodedOpcodes[i]; !strings.HasPrefix(decodedValue, "unknown") {
			for _, ref := range refs.opcodeRefs[opcode] {
				v := decodedValue
				*ref = &v
			}
		} else {
			for _, ref := range refs.opcodeRefs[opcode] {
				*ref = nil
			}
		}
	}

	// fill in message body results
	for i, body := range bodies {
		decodedValue := decodedBodies[i]
		if strings.HasPrefix(decodedValue, "unknown") {
			for _, ref := range refs.bodyRefs[body] {
				*ref = nil
			}
			continue
		}
		for _, ref := range refs.bodyRefs[body] {
			// unmarshal as JSON RawMessage to preserve order
			var rawData json.RawMessage
			if err := json.Unmarshal([]byte(decodedValue), &rawData); err != nil {
				log.Printf("Error: failed to decode message body %s, got json %v", body, decodedValue)
				continue
			}

			// unmarshal as map only to get message type and maybe process text_comment
			var tmpResult map[string]interface{}
			if err := json.Unmarshal([]byte(decodedValue), &tmpResult); err != nil {
				log.Printf("Error: failed to unmarshal message body to map %s, got json %v", body, decodedValue)
				continue
			}

			// back compatibility with old scheme for text_comment, many clients rely on it
			msgType, hasType := tmpResult["@type"].(string)
			text, hasText := tmpResult["text"].(string)
			if hasType && msgType == "text_comment" && hasText {
				backCompatJSON := map[string]interface{}{
					"type":    "text_comment", // deprecated
					"@type":   "text_comment",
					"comment": text,
				}
				if jsonData, err := json.Marshal(backCompatJSON); err == nil {
					result := json.RawMessage(jsonData)
					*ref = &result
				}
			} else {
				// for all other types, return raw JSON as is, to preserve fields order
				v := rawData
				*ref = &v
			}
		}
	}

	return nil
}
