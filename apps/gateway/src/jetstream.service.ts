import {
	Injectable,
	Logger,
	OnModuleDestroy,
	OnModuleInit,
} from '@nestjs/common';
import {
	AckPolicy,
	connect,
	JetStreamClient,
	JetStreamManager,
	NatsConnection,
	RetentionPolicy,
} from 'nats';

/**
 * JetStreamService - Manages the connection to NATS JetStream
 *
 * Why use the native client instead of the NestJS transporter?
 * - The NestJS transporter abstracts too much and doesn't expose msg.ack()/msg.nak()
 * - We need granular control over Streams, Consumers, and ACKs
 * - JetStream requires specific configuration the transporter doesn't support
 */
@Injectable()
export class JetStreamService
	implements OnModuleInit, OnModuleDestroy
{
	private readonly logger = new Logger(
		JetStreamService.name,
	);
	private connection: NatsConnection;
	private jetstream: JetStreamClient;
	private jetstreamManager: JetStreamManager;

	// Stream configuration
	private readonly STREAM_NAME = 'EVENTS';
	private readonly SUBJECT = 'events.process';
	private readonly DLQ_SUBJECT = 'events.failed'; // Dead Letter Queue

	async onModuleInit() {
		await this.connect();
		await this.setupStream();
	}

	async onModuleDestroy() {
		await this.connection?.drain();
	}

	/**
	 * Connects to the NATS server
	 */
	private async connect() {
		// In Docker the host is 'nats'. Locally use 'localhost'
		const server =
			process.env.NATS_URL || 'nats://localhost:4222';

		this.connection = await connect({ servers: server });
		this.jetstream = this.connection.jetstream();
		this.jetstreamManager =
			await this.connection.jetstreamManager();

		this.logger.log(
			`✅ Connected to NATS JetStream at ${server}`,
		);
	}

	/**
	 * Sets up the Stream where messages are stored
	 *
	 * What is a Stream?
	 * - It's like a message "database" in NATS
	 * - Messages are retained until they are processed (ACK)
	 * - Enables automatic retries and a Dead Letter Queue (DLQ)
	 */
	private async setupStream() {
		try {
			// Try to get the existing stream
			await this.jetstreamManager.streams.info(
				this.STREAM_NAME,
			);
			this.logger.log(
				`📦 Stream "${this.STREAM_NAME}" already exists`,
			);
		} catch {
			// If it doesn't exist, create it
			await this.jetstreamManager.streams.add({
				name: this.STREAM_NAME,
				subjects: [this.SUBJECT, this.DLQ_SUBJECT], // Subjects the stream listens to
				retention: RetentionPolicy.Workqueue, // Removes the message after ACK
			});
			this.logger.log(
				`📦 Stream "${this.STREAM_NAME}" created`,
			);
		}

		// Configurar Consumer con política de reintentos
		await this.setupConsumer();
	}

	/**
	 * Sets up the Durable Consumer
	 *
	 * What is a Durable Consumer?
	 * - Keeps track of which messages have been processed
	 * - Survives service restarts
	 * - ack_wait: If there's no ACK within 30s, the message is redelivered
	 * - max_deliver: After 5 failures, the message goes to the DLQ
	 */
	private async setupConsumer() {
		const consumerName = 'worker-consumer';

		try {
			await this.jetstreamManager.consumers.info(
				this.STREAM_NAME,
				consumerName,
			);
			this.logger.log(
				`👷 Consumer "${consumerName}" already exists`,
			);
		} catch {
			await this.jetstreamManager.consumers.add(
				this.STREAM_NAME,
				{
					durable_name: consumerName,
					ack_policy: AckPolicy.Explicit, // ACK manual obligatorio
					ack_wait: 30_000_000_000, // 30 segundos en nanosegundos
					max_deliver: 5, // 5 intentos máximo
					filter_subject: this.SUBJECT,
				},
			);
			this.logger.log(
				`👷 Consumer "${consumerName}" created`,
			);
		}
	}

	/**
	 * Publishes an event to the Stream
	 *
	 * @param data - Event payload
	 * @returns Publication confirmation with sequence number
	 */
	async publish(data: Record<string, unknown>) {
		const payload = JSON.stringify({
			...data,
			timestamp: new Date().toISOString(),
			id: crypto.randomUUID(),
		});

		// jetstream.publish() waits for server confirmation
		// Unlike basic NATS which is fire-and-forget
		const ack = await this.jetstream.publish(
			this.SUBJECT,
			new TextEncoder().encode(payload),
		);

		this.logger.log(
			`📤 Event published to ${this.SUBJECT} | seq: ${ack.seq}`,
		);

		return {
			success: true,
			sequence: ack.seq,
			subject: this.SUBJECT,
		};
	}
}
