import { Module } from '@nestjs/common';
import { GatewayController } from './gateway.controller';
import { GatewayService } from './gateway.service';
import { JetStreamService } from './jetstream.service';

@Module({
	imports: [],
	controllers: [GatewayController],
	providers: [GatewayService, JetStreamService],
})
export class GatewayModule {}
