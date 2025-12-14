import {
	Body,
	Controller,
	Get,
	Post,
} from '@nestjs/common';
import { GatewayService } from './gateway.service';
import { JetStreamService } from './jetstream.service';

/**
 * GatewayController - REST API that receives requests and turns them into events
 *
 * Flow:
 * 1. Client POSTs to /events with a payload
 * 2. Gateway publishes the event to JetStream
 * 3. JetStream persists the message and delivers it to the Worker
 */
@Controller()
export class GatewayController {
	constructor(
		private readonly gatewayService: GatewayService,
		private readonly jetStreamService: JetStreamService,
	) {}

	@Get()
	getHello(): string {
		return this.gatewayService.getHello();
	}

	@Get('health')
	health() {
		return { status: 'ok', service: 'gateway' };
	}

	/**
	 * POST /events - Publishes an event to be processed
	 *
	 * @param body - Any JSON payload
	 * @returns Confirmation with the message sequence number
	 */
	@Post('events')
	async publishEvent(
		@Body() body: Record<string, unknown>,
	) {
		return this.jetStreamService.publish(body);
	}
}
