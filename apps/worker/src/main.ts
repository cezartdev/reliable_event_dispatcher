import { NestFactory } from '@nestjs/core';
import { WorkerModule } from './worker.module';

async function bootstrap() {
	// Worker is a regular app that starts the Consumer in OnModuleInit
	// We don't use NestJS's Microservice because we need manual control
	// over ACK/NAK for JetStream
	const app = await NestFactory.create(WorkerModule);

	await app.listen(process.env.PORT ?? 3001);
	console.log(
		'🔧 Worker started - consuming events from JetStream',
	);
}
bootstrap();
