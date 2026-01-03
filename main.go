package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/joho/godotenv"
)

const BaseEndpoint = "AWS_BASE_ENDPOINT"
const QueueUrl = "AWS_QUEUE_URL"
const Region = "AWS_REGION"

func main() {
	err := godotenv.Load()
	if err != nil {
		fmt.Print(err)
		os.Exit(1)
		return
	}

	awsRegion := os.Getenv(Region)
	awsEndpoint := os.Getenv(BaseEndpoint)
	awsQueueUrl := os.Getenv(QueueUrl)

	svc := sqs.New(sqs.Options{
		Region:       os.Getenv(awsRegion),
		BaseEndpoint: aws.String(awsEndpoint),
	})

	signalCh := make(chan os.Signal, 1)
	signal.Notify(signalCh, syscall.SIGINT, syscall.SIGTERM, syscall.SIGQUIT)

	receiveParams := &sqs.ReceiveMessageInput{
		QueueUrl:            aws.String(awsQueueUrl),
		WaitTimeSeconds:     20,
		MaxNumberOfMessages: 1,
	}

	for {
		select {
		case <-signalCh:
			fmt.Println("saindo")
			return
		default:
			result, err := svc.ReceiveMessage(context.Background(), receiveParams)
			if err != nil {
				fmt.Print(err)
				continue
			}

			for _, msg := range result.Messages {
				fmt.Printf("Mensagem recebida: %s \n", *msg.Body)
				deleteParams := &sqs.DeleteMessageInput{
					QueueUrl:      aws.String(awsQueueUrl),
					ReceiptHandle: msg.ReceiptHandle,
				}

				_, err := svc.DeleteMessage(context.Background(), deleteParams)
				if err != nil {
					fmt.Print(err)
					continue
				}
			}
		}
	}
}
