package transform

import (
	"encoding/json"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

func InterfaceMapToStruct[T interface{}](inMap any) (strct T, err error) {
	marshalledMap, err := json.Marshal(inMap)
	if err != nil {
		return strct, err
	}

	err = json.Unmarshal(marshalledMap, &strct)
	if err != nil {
		return strct, err
	}

	return strct, nil
}

func InterfaceToJson(input any) (string, error) {
	jsonData, err := json.MarshalIndent(input, "", "  ")
	if err != nil {
		return "", err
	}

	return string(jsonData), nil
}

func StructToMap(s interface{}) map[string]interface{} {
	jsonData, _ := json.Marshal(s)
	var resultMap map[string]interface{}
	json.Unmarshal(jsonData, &resultMap)

	return resultMap
}

func StructToDynamoDBMap(s interface{}) map[string]types.AttributeValue {
	item, _ := attributevalue.MarshalMap(s)

	return item
}

func DynamoDBMapToStruct[structType interface{}](item map[string]types.AttributeValue) *structType {
	var target structType
	err := attributevalue.UnmarshalMap(item, &target)
	if err != nil {
		return nil
	}

	return &target
}
