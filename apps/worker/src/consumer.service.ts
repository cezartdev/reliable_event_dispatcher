import {
	Injectable,
	Logger,
	OnModuleDestroy,
	OnModuleInit,
} from '@nestjs/common';
import {
	ConsumerMessages,
	connect,
	JetStreamClient,
	JetStreamManager,
	JsMsg,
	NatsConnection,
} from 'nats';

/**
 * ConsumerService - Consumes and processes JetStream messages
 *
 * Features:
 * - Manual ACK: only acknowledge when processing succeeds
 * - NAK: negative-ack to trigger automatic retry
 * - Controlled chaos: 50% chance of simulated failure
 * - DLQ listener: captures messages that failed 5 times
 */
@Injectable()
export class ConsumerService
	implements OnModuleInit, OnModuleDestroy
{
	private readonly logger = new Logger(
		ConsumerService.name,
	);
	private connection: NatsConnection;
	private jetstream: JetStreamClient;
	private jetstreamManager: JetStreamManager;
	private consumer: ConsumerMessages;
	private isConnected = false;
	private isConsuming = false;

	// Must match the Gateway configuration
	private readonly STREAM_NAME = 'EVENTS';
	private readonly CONSUMER_NAME = 'worker-consumer';
	private readonly SUBJECT = 'events.process';
	private readonly DLQ_SUBJECT = 'events.failed';
	private readonly MAX_RETRIES = 5;

	async onModuleInit() {
		// Wait a bit for the Gateway to create the Stream first
		await this.delay(5000);
		await this.connect();
		await this.startConsuming();
		await this.startDLQListener();
	}

	async onModuleDestroy() {
		this.isConsuming = false;
		await this.consumer?.close();
		await this.connection?.drain();
	}

	private delay(ms: number) {
		return new Promise((resolve) =>
			setTimeout(resolve, ms),
		);
	}

	private async connect() {
		if (this.isConnected) return;

		const server =
			process.env.NATS_URL || 'nats://localhost:4222';

		this.connection = await connect({ servers: server });
		this.jetstream = this.connection.jetstream();
		this.jetstreamManager =
			await this.connection.jetstreamManager();

		this.isConnected = true;
		this.logger.log(
			`✅ Connected to NATS JetStream at ${server}`,
		);
	}

	/**
	 * Start the Consumer that listens for messages from the Stream
	 *
	 * Why use consume() instead of subscribe()?
	 * - consume() is pull-based: the Worker pulls messages when ready
	 * - Allows better backpressure control
	 * - Supports manual ACK per message
	 */
	private async startConsuming() {
		if (this.isConsuming) return;

		try {
			// Wait for the consumer to exist (created by Gateway)
			// Typing: object with a `consume()` method returning `Promise<ConsumerMessages>`
			let consumer:
				| { consume: () => Promise<ConsumerMessages> }
				| undefined;
			let retries = 0;
			const maxRetries = 30; // 30 attempts * 2s = 60s max wait

			while (!consumer && retries < maxRetries) {
				try {
					consumer = await this.jetstream.consumers.get(
						this.STREAM_NAME,
						this.CONSUMER_NAME,
					);
				} catch (error) {
					if (error.code === '404') {
						retries++;
						this.logger.warn(
							`⏳ Consumer not found, waiting... (attempt ${retries}/${maxRetries})`,
						);
						await this.delay(2000);
					} else {
						throw error;
					}
				}
			}

			if (!consumer) {
				throw new Error(
					`Consumer "${this.CONSUMER_NAME}" not found after ${maxRetries} attempts`,
				);
			}

			this.consumer = await consumer.consume();
			this.isConsuming = true;
			this.logger.log(
				`👂 Listening for messages on ${this.SUBJECT}`,
			);

			// Process messages in a loop
			this.processMessages();
		} catch (error) {
			this.logger.error(
				`Failed to start consumer: ${error.message}`,
			);
			// Only retry if we're not already consuming
			if (!this.isConsuming) {
				setTimeout(() => this.startConsuming(), 5000);
			}
		}
	}

	/**
	 * Message processing loop
	 */
	private async processMessages() {
		try {
			for await (const msg of this.consumer) {
				try {
					await this.handleMessage(msg);
				} catch (error) {
					this.logger.error(
						`Error handling message: ${error.message}`,
					);
				}
			}
		} catch (error) {
			this.logger.error(
				`Consumer iteration error: ${error.message}`,
			);
			// If the consumer closes, try to reconnect
			if (this.isConsuming) {
				this.isConsuming = false;
				setTimeout(() => this.startConsuming(), 5000);
			}
		}
	}

	/**
	 * Process an individual message
	 *
	 * The rules:
	 * - If processing succeeds → msg.ack()
	 * - If it fails → msg.nak() to schedule a retry
	 * - If it reaches the retry limit → NATS will move it to the DLQ
	 */
	private async handleMessage(msg: JsMsg) {
		const data = JSON.parse(
			new TextDecoder().decode(msg.data),
		);
		const deliveryCount = msg.info.deliveryCount + 1;

		this.logger.log(
			`📥 Received message | seq: ${msg.seq} | attempt: ${deliveryCount}/${this.MAX_RETRIES}`,
		);
		this.logger.debug(
			`📦 Payload: ${JSON.stringify(data)}`,
		);

		try {
			// 🎲 Controlled chaos: 50% chance of failure
			await this.processWithChaos(data, msg.seq);

			// ✅ Procesamiento exitoso - confirmar mensaje
			msg.ack();
			this.logger.log(
				`✅ Message ${msg.seq} processed successfully`,
			);
		} catch (error) {
			this.logger.warn(
				`❌ Message ${msg.seq} failed (attempt ${deliveryCount}/${this.MAX_RETRIES}): ${error.message}`,
			);

			if (deliveryCount >= this.MAX_RETRIES) {
				// Máximo de reintentos alcanzado - mover a DLQ manualmente
				await this.moveToDeadLetterQueue(
					data,
					error.message,
					deliveryCount,
				);
				msg.ack(); // ACK para que no siga reintentando
			} else {
				// NAK con delay para reintento
				// El delay incrementa exponencialmente: 2s, 4s, 8s, 16s
				const delayMs = Math.min(
					2 ** deliveryCount * 1000,
					30000,
				);
				msg.nak(delayMs);
				this.logger.log(`🔄 Will retry in ${delayMs}ms`);
			}
		}
	}

	/**
	 * Process the event with a 50% chance of failure
	 *
	 * Why do this?
	 * - Simulates real failures (DB down, external service down, etc.)
	 * - Demonstrates system resiliency
	 * - Allows observing retry behavior
	 */
	private async processWithChaos(
		data: Record<string, unknown>,
		seq: number,
	): Promise<void> {
		// Simulate asynchronous work
		await this.delay(500);

		// 🎲 50% chance of failure
		if (Math.random() < 0.5) {
			throw new Error('CHAOS: Random failure occurred!');
		}

		// Real business logic would go here
		this.logger.log(
			`🔧 Processing event ${seq}: ${JSON.stringify(data)}`,
		);
	}

	/**
	 * Move a failed message to the Dead Letter Queue
	 */
	private async moveToDeadLetterQueue(
		originalData: Record<string, unknown>,
		errorMessage: string,
		attempts: number,
	) {
		const dlqPayload = {
			originalData,
			error: errorMessage,
			attempts,
			failedAt: new Date().toISOString(),
		};

		await this.jetstream.publish(
			this.DLQ_SUBJECT,
			new TextEncoder().encode(JSON.stringify(dlqPayload)),
		);

		this.logger.error(
			`💀 Message moved to DLQ after ${attempts} failed attempts`,
		);
	}

	/**
	 * Listener for the Dead Letter Queue
	 *
	 * Messages that failed 5 times arrive here.
	 * In production this would send alerts, persist to a DB, etc.
	 */
	private async startDLQListener() {
		// Create DLQ consumer if it doesn't exist
		const dlqConsumerName = 'dlq-consumer';

		try {
			await this.jetstreamManager.consumers.add(
				this.STREAM_NAME,
				{
					durable_name: dlqConsumerName,
					filter_subject: this.DLQ_SUBJECT,
				},
			);
		} catch {
			// If it already exists, that's fine
		}

		try {
			const dlqConsumer =
				await this.jetstream.consumers.get(
					this.STREAM_NAME,
					dlqConsumerName,
				);
			const dlqMessages = await dlqConsumer.consume();

			this.logger.log(
				`🚨 DLQ Listener started on ${this.DLQ_SUBJECT}`,
			);

			// Process DLQ messages
			(async () => {
				try {
					for await (const msg of dlqMessages) {
						try {
							const data = JSON.parse(
								new TextDecoder().decode(msg.data),
							);

							this.logger.error('═'.repeat(60));
							this.logger.error(
								'🚨 ALERTA CRÍTICA: MENSAJE MUERTO',
							);
							this.logger.error(
								`📦 Data: ${JSON.stringify(data, null, 2)}`,
							);
							this.logger.error('═'.repeat(60));

							msg.ack();
						} catch (error) {
							this.logger.error(
								`Error processing DLQ message: ${error.message}`,
							);
							msg.ack(); // ACK anyway to prevent infinite loop
						}
					}
				} catch (error) {
					this.logger.error(
						`DLQ consumer iteration error: ${error.message}`,
					);
				}
			})();
		} catch (error) {
			this.logger.error(
				`Failed to start DLQ listener: ${error.message}`,
			);
		}
	}
}
