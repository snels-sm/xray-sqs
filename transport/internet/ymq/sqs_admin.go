// The admin side of the queue client: the raw SQS client the provisioning
// calls need, taken from the construction NewQueueClient uses, and the
// AdminClient over it.
package ymq

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"

	"github.com/xtls/xray-core/transport/internet"
)

// newSqsClient returns the raw SQS client behind NewQueueClient, with the
// same validation of cfg, endpoint, credentials and HTTP pool, for callers
// that need the service client itself: the provisioning's admin calls.
func newSqsClient(ctx context.Context, cfg ClientConfig, streamSettings *internet.MemoryStreamConfig) (*sqs.Client, error) {
	q, err := newSqsQueue(ctx, cfg, streamSettings)
	if err != nil {
		return nil, err
	}
	return q.client, nil
}

// newAdminClient builds the AdminClient of the provisioning from the same
// ClientConfig and stream settings as NewQueueClient.
func newAdminClient(ctx context.Context, cfg ClientConfig, streamSettings *internet.MemoryStreamConfig) (AdminClient, error) {
	client, err := newSqsClient(ctx, cfg, streamSettings)
	if err != nil {
		return nil, err
	}
	return &sqsAdmin{client: client}, nil
}

// sqsAdmin is the AdminClient over the SQS-compatible API of Yandex Message
// Queue. It returns the service's error as it comes, so the provisioning can
// read the error code; nothing here deletes or purges a queue.
type sqsAdmin struct {
	client *sqs.Client
}

// GetQueueUrl implements AdminClient.
func (a *sqsAdmin) GetQueueUrl(ctx context.Context, queueName string) (string, error) {
	out, err := a.client.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: aws.String(queueName)})
	if err != nil {
		return "", err
	}
	return aws.ToString(out.QueueUrl), nil
}

// GetQueueAttributes implements AdminClient.
func (a *sqsAdmin) GetQueueAttributes(ctx context.Context, queueURL string, attributeNames []string) (map[string]string, error) {
	names := make([]types.QueueAttributeName, len(attributeNames))
	for i, name := range attributeNames {
		names[i] = types.QueueAttributeName(name)
	}
	out, err := a.client.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{
		QueueUrl:       aws.String(queueURL),
		AttributeNames: names,
	})
	if err != nil {
		return nil, err
	}
	return out.Attributes, nil
}

// CreateQueue implements AdminClient.
func (a *sqsAdmin) CreateQueue(ctx context.Context, queueName string, attributes map[string]string) (string, error) {
	out, err := a.client.CreateQueue(ctx, &sqs.CreateQueueInput{
		QueueName:  aws.String(queueName),
		Attributes: attributes,
	})
	if err != nil {
		return "", err
	}
	return aws.ToString(out.QueueUrl), nil
}

// SetQueueAttributes implements AdminClient.
func (a *sqsAdmin) SetQueueAttributes(ctx context.Context, queueURL string, attributes map[string]string) error {
	_, err := a.client.SetQueueAttributes(ctx, &sqs.SetQueueAttributesInput{
		QueueUrl:   aws.String(queueURL),
		Attributes: attributes,
	})
	return err
}
