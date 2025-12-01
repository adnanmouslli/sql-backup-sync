import { Module } from '@nestjs/common';
import { ConfigModule, ConfigService } from '@nestjs/config';
import { BackupModule } from './backup/backup.module';
import { ScheduleModule } from '@nestjs/schedule'; 

@Module({
  imports: [
    ConfigModule.forRoot({
      isGlobal: true,
      expandVariables: true,
    }),
    ScheduleModule.forRoot(),
    BackupModule,
  
  ],
  providers: [],
  exports: [],
})
export class AppModule {}
