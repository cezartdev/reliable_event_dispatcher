import { NestFactory } from '@nestjs/core';
import { GatewayModule } from './gateway.module';

async function bootstrap() {
	const app = await NestFactory.create(GatewayModule);
	await app.listen(process.env.PORT ?? 3000);
	console.log('🚀 Gateway HTTP listening on port 3000');
}
bootstrap();
